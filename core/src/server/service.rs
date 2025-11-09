use std::pin::Pin;
use std::sync::Arc;
use tokio::sync::mpsc;
use tokio_stream::{wrappers::UnboundedReceiverStream, Stream, StreamExt};
use tonic::{Request, Response, Status};
use uuid::Uuid;

use crate::protocol::{
    matrix_service_server::MatrixService, server_message::MessageType, Empty, ListenRequest,
    MessageAck, PrivateReply, RegisterRequest, RegisterResponse, ServerMessage, TopicMessage,
};
use crate::server::state::ServerState;

pub struct MatrixServiceImpl {
    state: Arc<ServerState>,
    // Channel to send client messages to server UI
    pub client_message_tx: mpsc::UnboundedSender<ClientMessageEvent>,
}

/// Events from clients that the server UI needs to display
#[derive(Clone, Debug)]
pub enum ClientMessageEvent {
    TopicMessage {
        topic: String,
        client_id: String,
        client_name: String,
        content: String,
    },
    PrivateReply {
        client_id: String,
        client_name: String,
        content: String,
    },
    ClientJoined {
        client_id: String,
        client_name: String,
        topic: String,
    },
    ClientLeft {
        client_id: String,
        client_name: String,
    },
}

impl MatrixServiceImpl {
    pub fn new(
        state: Arc<ServerState>,
        client_message_tx: mpsc::UnboundedSender<ClientMessageEvent>,
    ) -> Self {
        Self {
            state,
            client_message_tx,
        }
    }
}

#[tonic::async_trait]
impl MatrixService for MatrixServiceImpl {
    type ListenTopicStream = Pin<Box<dyn Stream<Item = Result<ServerMessage, Status>> + Send>>;

    async fn register_client(
        &self,
        request: Request<RegisterRequest>,
    ) -> Result<Response<RegisterResponse>, Status> {
        let register_req = request.into_inner();
        let client_name = register_req.client_name;
        let topic = register_req.topic;

        tracing::info!("Registering client '{}' for topic '{}'", client_name, topic);

        let client_id = self
            .state
            .add_client(client_name.clone(), topic.clone())
            .await;

        self.client_message_tx
            .send(ClientMessageEvent::ClientJoined {
                client_id: client_id.clone(),
                client_name: client_name.clone(),
                topic: topic.clone(),
            })
            .map_err(|e| Status::internal(e.to_string()))?;

        tracing::info!("Client '{}' registered with ID {}", client_name, client_id);

        Ok(Response::new(RegisterResponse { client_id }))
    }

    async fn listen_topic(
        &self,
        request: Request<ListenRequest>,
    ) -> Result<Response<Self::ListenTopicStream>, Status> {
        let listen_req = request.into_inner();
        let client_id = listen_req.client_id;

        tracing::info!("Client {} starting to listen for messages", client_id);

        let client = self
            .state
            .get_client(&client_id)
            .await
            .ok_or(Status::not_found("Client not found"))?;

        let (tx, rx) = mpsc::unbounded_channel();
        self.state
            .subscribe_client(&client_id, tx)
            .await
            .map_err(|e| Status::internal(e))?;

        let state = self.state.clone();
        let client_message_tx = self.client_message_tx.clone();
        let stream = UnboundedReceiverStream::new(rx).map(Ok);

        tokio::spawn(async move {
            // Wait for stream to end (client disconnects)
            tokio::time::sleep(tokio::time::Duration::from_secs(u64::MAX)).await;
            state.remove_client(&client_id).await;
            let _ = client_message_tx.send(ClientMessageEvent::ClientLeft {
                client_id: client_id,
                client_name: client.name,
            });
        });

        Ok(Response::new(Box::pin(stream)))
    }

    async fn send_topic_message(
        &self,
        request: Request<TopicMessage>,
    ) -> Result<Response<Empty>, Status> {
        let topic_msg = request.into_inner();

        tracing::info!(
            "Received topic message from {} in topic '{}'",
            topic_msg.sender_name,
            topic_msg.topic
        );

        let _ = self
            .state
            .get_client(&topic_msg.sender_id)
            .await
            .ok_or(Status::not_found("Client not found in topic"))?;

        let _ = self
            .client_message_tx
            .send(ClientMessageEvent::TopicMessage {
                topic: topic_msg.topic.clone(),
                client_id: topic_msg.sender_id.clone(),
                client_name: topic_msg.sender_name.clone(),
                content: topic_msg.content.clone(),
            })
            .map_err(|e| Status::internal(e.to_string()))?;

        let topic = topic_msg.topic.clone();
        let message_id = Uuid::new_v4().to_string();

        let server_msg = ServerMessage {
            message_id: message_id.clone(),
            message_type: Some(MessageType::TopicMessage(topic_msg)),
        };

        self.state.broadcast_to_topic(&topic, server_msg).await.map_err(|e| Status::internal(e))?;
        Ok(Response::new(Empty {}))
    }

    async fn reply_to_morpheus(
        &self,
        request: Request<PrivateReply>,
    ) -> Result<Response<Empty>, Status> {
        let reply = request.into_inner();

        tracing::info!("Received private reply from client {}", reply.sender_id);

        let client = self
            .state
            .get_client(&reply.sender_id)
            .await
            .ok_or(Status::not_found("Client not found"))?;

        self.client_message_tx
            .send(ClientMessageEvent::PrivateReply {
                client_id: client.id,
                client_name: client.name,
                content: reply.content,
            })
            .map(|_| Response::new(Empty {}))
            .map_err(|e| Status::internal(e.to_string()))
    }

    async fn ack_private_message(
        &self,
        request: Request<MessageAck>,
    ) -> Result<Response<Empty>, Status> {
        let ack = request.into_inner();

        tracing::info!("Received acknowledgment for message {}", ack.message_id);

        self.state.acknowledge_message(&ack.message_id).await;

        Ok(Response::new(Empty {}))
    }
}
