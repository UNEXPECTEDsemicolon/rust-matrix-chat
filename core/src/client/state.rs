use anyhow::anyhow;
use std::sync::Arc;
use tokio::sync::{mpsc, Mutex};
use tonic::transport::Channel;

use crate::protocol::{
    matrix_service_client::MatrixServiceClient, server_message::MessageType, ListenRequest,
    MessageAck, PrivateReply, RegisterRequest, TopicMessage,
};

/// Events that the client UI needs to handle
#[derive(Clone, Debug)]
pub enum ClientEvent {
    GlobalMessage {
        content: String,
        timestamp: i64,
    },
    TopicMessage {
        topic: String,
        sender_name: String,
        content: String,
        timestamp: i64,
    },
    PrivateMessage {
        message_id: String,
        content: String,
        timestamp: i64,
        requires_ack: bool,
    },
    Connected,
    Disconnected,
    Error(String),
}

pub struct ClientState {
    client_id: String,
    client_name: String,
    topic: String,
    grpc_client: Mutex<MatrixServiceClient<Channel>>,
    event_tx: mpsc::UnboundedSender<ClientEvent>,
    last_morpheus_message: Mutex<Option<String>>,
}

impl ClientState {
    pub async fn new(
        server_addr: String,
        client_name: String,
        topic: String,
        event_tx: mpsc::UnboundedSender<ClientEvent>,
    ) -> Result<Arc<Self>, anyhow::Error> {
        let mut grpc_client = MatrixServiceClient::connect(server_addr).await?;

        let register_request = RegisterRequest {
            client_name: client_name.clone(),
            topic: topic.clone(),
        };

        let register_response = grpc_client.register_client(register_request).await?;
        let client_id = register_response.into_inner().client_id;
        tracing::info!("Client registered with ID: {}", client_id);

        Ok(Arc::new(Self {
            client_id,
            client_name,
            topic,
            grpc_client: Mutex::new(grpc_client),
            event_tx,
            last_morpheus_message: Mutex::new(None),
        }))
    }

    pub async fn listen_topic(self: Arc<Self>) -> Result<(), anyhow::Error> {
        let request = ListenRequest {
            client_id: self.client_id.clone(),
        };

        let response = self.grpc_client.lock().await.listen_topic(request).await?;
        let mut stream = response.into_inner();

        self.event_tx.send(ClientEvent::Connected)?;

        while let Ok(Some(message)) = stream.message().await {
            let event = match message.message_type {
                Some(MessageType::Global(global_msg)) => {
                    *self.last_morpheus_message.lock().await = Some(message.message_id.clone());
                    ClientEvent::GlobalMessage {
                        content: global_msg.content,
                        timestamp: global_msg.timestamp,
                    }
                }
                Some(MessageType::TopicMessage(topic_msg)) => ClientEvent::TopicMessage {
                    topic: topic_msg.topic,
                    sender_name: topic_msg.sender_name,
                    content: topic_msg.content,
                    timestamp: topic_msg.timestamp,
                },
                Some(MessageType::Private(private_msg)) => {
                    *self.last_morpheus_message.lock().await = Some(message.message_id.clone());

                    if private_msg.requires_ack {
                        let ack = MessageAck {
                            message_id: message.message_id.clone(),
                        };
                        self.grpc_client
                            .lock()
                            .await
                            .ack_private_message(ack)
                            .await?;
                    }

                    ClientEvent::PrivateMessage {
                        message_id: message.message_id,
                        content: private_msg.content,
                        timestamp: private_msg.timestamp,
                        requires_ack: private_msg.requires_ack,
                    }
                }
                None => continue,
            };

            self.event_tx.send(event)?;
        }

        self.event_tx.send(ClientEvent::Disconnected)?;
        Ok(())
    }

    pub async fn send_topic_message(&self, content: String) -> Result<(), anyhow::Error> {
        let message = TopicMessage {
            topic: self.topic.clone(),
            sender_id: self.client_id.clone(),
            sender_name: self.client_name.clone(),
            content,
            timestamp: chrono::Utc::now().timestamp(),
        };

        self.grpc_client
            .lock()
            .await
            .send_topic_message(message)
            .await?;
        Ok(())
    }

    pub async fn reply_to_morpheus(&self, content: String) -> Result<(), anyhow::Error> {
        let has_message = self.last_morpheus_message.lock().await.is_some();
        if !has_message {
            return Err(anyhow!("No message from Morpheus to reply to"));
        }

        let reply = PrivateReply {
            sender_id: self.client_id.clone(),
            content,
            timestamp: chrono::Utc::now().timestamp(),
        };

        self.grpc_client
            .lock()
            .await
            .reply_to_morpheus(reply)
            .await?;
        Ok(())
    }

    pub fn get_client_name(&self) -> &str {
        &self.client_name
    }

    pub fn get_topic(&self) -> &str {
        &self.topic
    }
}
