use crate::protocol::ServerMessage;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use tokio::sync::{mpsc, RwLock};
use uuid::Uuid;

#[derive(Clone, Debug)]
pub struct ClientInfo {
    pub id: String,
    pub name: String,
    pub topic: String,
    pub sender: Option<mpsc::UnboundedSender<ServerMessage>>,
}

#[derive(Clone, Debug)]
pub struct TopicInfo {
    pub name: String,
    pub clients: HashSet<String>,
}

pub struct ServerState {
    // client_id -> ClientInfo
    clients: RwLock<HashMap<String, ClientInfo>>,
    // topic -> set of client_ids
    topics: RwLock<HashMap<String, HashSet<String>>>,
    // message_id -> (client_id, timestamp)
    pending_acks: RwLock<HashMap<String, (String, i64)>>,
}

impl ServerState {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            clients: RwLock::new(HashMap::new()),
            topics: RwLock::new(HashMap::new()),
            pending_acks: RwLock::new(HashMap::new()),
        })
    }

    pub async fn add_client(&self, client_name: String, topic: String) -> String {
        let client_id = Uuid::new_v4().to_string();

        let client_info = ClientInfo {
            id: client_id.clone(),
            name: client_name,
            topic: topic.clone(),
            sender: None,
        };

        self.clients
            .write()
            .await
            .insert(client_id.clone(), client_info);

        self.topics
            .write()
            .await
            .entry(topic)
            .or_insert_with(HashSet::new)
            .insert(client_id.clone());

        tracing::info!("Client {} added to server", client_id);
        client_id
    }

    pub async fn remove_client(&self, client_id: &str) {
        if let Some(client_info) = self.clients.write().await.remove(client_id) {
            let mut topics = self.topics.write().await;
            if let Some(topic_clients) = topics.get_mut(&client_info.topic) {
                topic_clients.remove(client_id);

                if topic_clients.is_empty() {
                    topics.remove(&client_info.topic);
                }
            }

            tracing::info!("Client {} removed from server", client_id);
        }
    }

    pub async fn get_client(&self, client_id: &str) -> Option<ClientInfo> {
        self.clients.read().await.get(client_id).cloned()
    }

    pub async fn get_all_clients(&self) -> Vec<ClientInfo> {
        self.clients.read().await.values().cloned().collect()
    }

    pub async fn get_clients_in_topic(&self, topic: &str) -> Vec<ClientInfo> {
        if let Some(client_ids) = self.topics.read().await.get(topic) {
            let clients = self.clients.read().await;
            client_ids
                .iter()
                .filter_map(|id| clients.get(id).cloned())
                .collect()
        } else {
            Default::default()
        }
    }

    pub async fn subscribe_client(
        &self,
        client_id: &str,
        sender: mpsc::UnboundedSender<ServerMessage>,
    ) -> Result<(), String> {
        let mut clients = self.clients.write().await;
        let client_info = clients
            .get_mut(client_id)
            .ok_or(format!("Client {} not found", client_id))?;
        client_info.sender = Some(sender);
        tracing::info!("Client {} subscribed to messages", client_id);
        Ok(())
    }

    pub async fn get_all_topics(&self) -> Vec<TopicInfo> {
        self.topics
            .read()
            .await
            .iter()
            .map(|(name, clients)| TopicInfo {
                name: name.clone(),
                clients: clients.clone(),
            })
            .collect()
    }

    pub async fn broadcast_global(&self, message: ServerMessage) -> usize {
        let count = self
            .clients
            .read()
            .await
            .values()
            .filter_map(|client| {
                client.sender.as_ref().map(|sender| {
                    sender.send(message.clone()).inspect_err(|e| {
                        tracing::error!("Failed to send message to client {}: {}", client.id, e);
                    })
                })
            })
            .count();

        tracing::info!("Global message sent to {} clients", count);
        count
    }

    pub async fn broadcast_to_topic(
        &self,
        topic: &str,
        message: ServerMessage,
    ) -> Result<usize, String> {
        let clients = self.clients.read().await;

        let count = self
            .topics
            .read()
            .await
            .get(topic)
            .ok_or(format!("Topic {} not found", topic))?
            .iter()
            .filter_map(|client_id| {
                clients
                    .get(client_id)?
                    .sender
                    .as_ref()?
                    .send(message.clone())
                    .inspect_err(|e| {
                        tracing::error!("Failed to send message to client {}: {}", client_id, e);
                    })
                    .ok()
            })
            .count();

        tracing::info!(
            "Topic message sent to {} clients in topic '{}'",
            count,
            topic
        );
        Ok(count)
    }

    pub async fn send_private(
        &self,
        client_id: &str,
        message: ServerMessage,
    ) -> Result<(), String> {
        self.clients
            .read()
            .await
            .get(client_id)
            .ok_or_else(|| format!("Client {} not found", client_id))?
            .sender
            .as_ref()
            .ok_or_else(|| format!("Client {} is not subscribed", client_id))?
            .send(message.clone())
            .map_err(|e| format!("Failed to send message to client {}: {}", client_id, e))?;

        // Track pending acknowledgment if required
        if let Some(msg_type) = &message.message_type {
            use crate::protocol::server_message::MessageType;
            if let MessageType::Private(private_msg) = msg_type {
                if private_msg.requires_ack {
                    self.pending_acks.write().await.insert(
                        message.message_id.clone(),
                        (client_id.to_string(), private_msg.timestamp),
                    );
                }
            }
        }

        tracing::info!("Private message sent to client {}", client_id);
        Ok(())
    }

    pub async fn acknowledge_message(&self, message_id: &str) -> Option<(String, i64)> {
        self.pending_acks
            .write()
            .await
            .remove(message_id)
            .inspect(|(_, _)| {
                tracing::info!("Message {} acknowledged", message_id);
            })
    }

    pub async fn get_pending_acks(&self) -> Vec<(String, String, i64)> {
        self.pending_acks
            .read()
            .await
            .iter()
            .map(|(msg_id, (client_id, ts))| (msg_id.clone(), client_id.clone(), *ts))
            .collect()
    }
}

impl Default for ServerState {
    fn default() -> Self {
        Self {
            clients: RwLock::new(HashMap::new()),
            topics: RwLock::new(HashMap::new()),
            pending_acks: RwLock::new(HashMap::new()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::{server_message::MessageType, GlobalMessage};

    #[tokio::test]
    async fn test_add_and_remove_client() {
        let state = ServerState::new();

        let client_id = state
            .add_client("test_user".to_string(), "topic1".to_string())
            .await;

        let client = state.get_client(&client_id).await;
        assert!(client.is_some());
        assert_eq!(client.unwrap().name, "test_user");

        state.remove_client(&client_id).await;

        let client = state.get_client(&client_id).await;
        assert!(client.is_none());
    }

    #[tokio::test]
    async fn test_topic_management() {
        let state = ServerState::new();

        let client1 = state
            .add_client("user1".to_string(), "topic1".to_string())
            .await;
        let client2 = state
            .add_client("user2".to_string(), "topic1".to_string())
            .await;

        let clients = state.get_clients_in_topic("topic1").await;
        assert_eq!(clients.len(), 2);

        let topics = state.get_all_topics().await;
        assert_eq!(topics.len(), 1);
        assert_eq!(topics[0].clients.len(), 2);

        state.remove_client(&client1).await;
        state.remove_client(&client2).await;

        let topics = state.get_all_topics().await;
        assert_eq!(topics.len(), 0);
    }

    #[tokio::test]
    async fn test_multiple_topics() {
        let state = ServerState::new();

        let _client1 = state
            .add_client("user1".to_string(), "topic1".to_string())
            .await;
        let _client2 = state
            .add_client("user2".to_string(), "topic2".to_string())
            .await;
        let _client3 = state
            .add_client("user3".to_string(), "topic1".to_string())
            .await;

        let topics = state.get_all_topics().await;
        assert_eq!(topics.len(), 2);

        let topic1_clients = state.get_clients_in_topic("topic1").await;
        assert_eq!(topic1_clients.len(), 2);

        let topic2_clients = state.get_clients_in_topic("topic2").await;
        assert_eq!(topic2_clients.len(), 1);
    }

    #[tokio::test]
    async fn test_broadcast_global() {
        let state = ServerState::new();
        let (tx1, mut rx1) = mpsc::unbounded_channel();
        let (tx2, mut rx2) = mpsc::unbounded_channel();

        let client1 = state
            .add_client("user1".to_string(), "topic1".to_string())
            .await;
        let client2 = state
            .add_client("user2".to_string(), "topic2".to_string())
            .await;

        state.subscribe_client(&client1, tx1).await.unwrap();
        state.subscribe_client(&client2, tx2).await.unwrap();

        let msg = ServerMessage {
            message_id: "test123".to_string(),
            message_type: Some(MessageType::Global(GlobalMessage {
                content: "Test global".to_string(),
                timestamp: 123456,
            })),
        };

        let count = state.broadcast_global(msg).await;
        assert_eq!(count, 2);

        assert!(rx1.try_recv().is_ok());
        assert!(rx2.try_recv().is_ok());
    }

    #[tokio::test]
    async fn test_broadcast_to_topic() {
        let state = ServerState::new();
        let (tx1, mut rx1) = mpsc::unbounded_channel();
        let (tx2, mut rx2) = mpsc::unbounded_channel();
        let (tx3, mut rx3) = mpsc::unbounded_channel();

        let client1 = state
            .add_client("user1".to_string(), "topic1".to_string())
            .await;
        let client2 = state
            .add_client("user2".to_string(), "topic1".to_string())
            .await;
        let client3 = state
            .add_client("user3".to_string(), "topic2".to_string())
            .await;

        state.subscribe_client(&client1, tx1).await.unwrap();
        state.subscribe_client(&client2, tx2).await.unwrap();
        state.subscribe_client(&client3, tx3).await.unwrap();

        let msg = ServerMessage {
            message_id: "test123".to_string(),
            message_type: Some(MessageType::Global(GlobalMessage {
                content: "Test topic".to_string(),
                timestamp: 123456,
            })),
        };

        let count = state.broadcast_to_topic("topic1", msg).await.unwrap();
        assert_eq!(count, 2);

        assert!(rx1.try_recv().is_ok());
        assert!(rx2.try_recv().is_ok());
        assert!(rx3.try_recv().is_err());
    }

    #[tokio::test]
    async fn test_send_private() {
        let state = ServerState::new();
        let (tx, mut rx) = mpsc::unbounded_channel();

        let client_id = state
            .add_client("user1".to_string(), "topic1".to_string())
            .await;

        state.subscribe_client(&client_id, tx).await.unwrap();

        let msg = ServerMessage {
            message_id: "private123".to_string(),
            message_type: Some(MessageType::Private(crate::protocol::PrivateMessage {
                content: "Private test".to_string(),
                timestamp: 123456,
                requires_ack: true,
            })),
        };

        let result = state.send_private(&client_id, msg).await;
        assert!(result.is_ok());

        assert!(rx.try_recv().is_ok());

        let pending = state.get_pending_acks().await;
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].0, "private123");
    }

    #[tokio::test]
    async fn test_acknowledge_message() {
        let state = ServerState::new();
        let (tx, _rx) = mpsc::unbounded_channel();

        let client_id = state
            .add_client("user1".to_string(), "topic1".to_string())
            .await;

        state.subscribe_client(&client_id, tx).await.unwrap();

        let msg = ServerMessage {
            message_id: "ack123".to_string(),
            message_type: Some(MessageType::Private(crate::protocol::PrivateMessage {
                content: "Ack test".to_string(),
                timestamp: 123456,
                requires_ack: true,
            })),
        };

        state.send_private(&client_id, msg).await.unwrap();

        let pending_before = state.get_pending_acks().await;
        assert_eq!(pending_before.len(), 1);

        let ack_result = state.acknowledge_message("ack123").await;
        assert!(ack_result.is_some());
        assert_eq!(ack_result.unwrap().0, client_id);

        let pending_after = state.get_pending_acks().await;
        assert_eq!(pending_after.len(), 0);
    }

    #[tokio::test]
    async fn test_get_all_clients() {
        let state = ServerState::new();

        let _client1 = state
            .add_client("user1".to_string(), "topic1".to_string())
            .await;
        let _client2 = state
            .add_client("user2".to_string(), "topic2".to_string())
            .await;

        let all_clients = state.get_all_clients().await;
        assert_eq!(all_clients.len(), 2);
    }
}
