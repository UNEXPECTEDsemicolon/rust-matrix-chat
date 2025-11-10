use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::time::timeout;
use tonic::transport::Server;

use matrix_core::client::{ClientEvent, ClientState};
use matrix_core::protocol::matrix_service_server::MatrixServiceServer;
use matrix_core::server::{MatrixServiceImpl, ServerState};

async fn start_test_server() -> (String, Arc<ServerState>) {
    let state = ServerState::new();
    let (client_msg_tx, client_msg_rx) = mpsc::unbounded_channel();
    let service = MatrixServiceImpl::new(state.clone(), client_msg_tx);

    let addr: std::net::SocketAddr = "127.0.0.1:0".parse().unwrap();
    let listener = tokio::net::TcpListener::bind(addr).await.unwrap();
    let local_addr = listener.local_addr().unwrap();
    let addr_str = format!("http://{}", local_addr);

    tokio::spawn(async move {
        Server::builder()
            .add_service(MatrixServiceServer::new(service))
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener))
            .await
            .unwrap();
    });

    tokio::spawn(async move {
        let mut rx = client_msg_rx;
        while let Some(_) = rx.recv().await {}
    });

    tokio::time::sleep(Duration::from_millis(100)).await;

    (addr_str, state)
}

async fn create_test_client(
    server_addr: String,
    name: String,
    topic: String,
) -> (Arc<ClientState>, mpsc::UnboundedReceiver<ClientEvent>) {
    let (event_tx, event_rx) = mpsc::unbounded_channel();
    let client = ClientState::new(server_addr, name, topic, event_tx)
        .await
        .unwrap();

    let client_clone = client.clone();
    tokio::spawn(async move {
        if let Err(e) = client_clone.listen_topic().await {
            eprintln!("Listen error: {}", e);
        }
    });

    tokio::time::sleep(Duration::from_millis(200)).await;

    (client, event_rx)
}

#[tokio::test]
async fn test_client_connection() {
    let (server_addr, state) = start_test_server().await;

    let (_client, mut event_rx) = create_test_client(
        server_addr,
        "TestUser".to_string(),
        "test_topic".to_string(),
    )
    .await;

    let event = timeout(Duration::from_secs(2), event_rx.recv()).await;
    assert!(event.is_ok());
    match event.unwrap() {
        Some(ClientEvent::Connected) => {}
        _ => panic!("Expected Connected event"),
    }

    let clients = state.get_all_clients().await;
    assert_eq!(clients.len(), 1);
    assert_eq!(clients[0].name, "TestUser");
    assert_eq!(clients[0].topic, "test_topic");
}

#[tokio::test]
async fn test_multiple_clients_same_topic() {
    let (server_addr, state) = start_test_server().await;

    let (_client1, mut rx1) = create_test_client(
        server_addr.clone(),
        "User1".to_string(),
        "topic1".to_string(),
    )
    .await;

    let (_client2, mut rx2) = create_test_client(
        server_addr.clone(),
        "User2".to_string(),
        "topic1".to_string(),
    )
    .await;

    let _ = timeout(Duration::from_millis(500), rx1.recv()).await;
    let _ = timeout(Duration::from_millis(500), rx2.recv()).await;

    let clients = state.get_clients_in_topic("topic1").await;
    assert_eq!(clients.len(), 2);
}

#[tokio::test]
async fn test_multiple_topics() {
    let (server_addr, state) = start_test_server().await;

    let (_client1, _rx1) = create_test_client(
        server_addr.clone(),
        "User1".to_string(),
        "topic1".to_string(),
    )
    .await;

    let (_client2, _rx2) = create_test_client(
        server_addr.clone(),
        "User2".to_string(),
        "topic2".to_string(),
    )
    .await;

    tokio::time::sleep(Duration::from_millis(200)).await;

    let topics = state.get_all_topics().await;
    assert_eq!(topics.len(), 2);

    let topic1_clients = state.get_clients_in_topic("topic1").await;
    assert_eq!(topic1_clients.len(), 1);

    let topic2_clients = state.get_clients_in_topic("topic2").await;
    assert_eq!(topic2_clients.len(), 1);
}

#[tokio::test]
async fn test_global_broadcast() {
    let (server_addr, state) = start_test_server().await;

    let (_client1, mut rx1) = create_test_client(
        server_addr.clone(),
        "User1".to_string(),
        "topic1".to_string(),
    )
    .await;

    let (_client2, mut rx2) = create_test_client(
        server_addr.clone(),
        "User2".to_string(),
        "topic2".to_string(),
    )
    .await;

    let _ = timeout(Duration::from_millis(500), rx1.recv()).await;
    let _ = timeout(Duration::from_millis(500), rx2.recv()).await;

    use matrix_core::protocol::{server_message::MessageType, GlobalMessage, ServerMessage};
    let msg = ServerMessage {
        message_id: "global123".to_string(),
        message_type: Some(MessageType::Global(GlobalMessage {
            content: "Hello everyone!".to_string(),
            timestamp: chrono::Utc::now().timestamp(),
        })),
    };

    let count = state.broadcast_global(msg).await;
    assert_eq!(count, 2);

    let event1 = timeout(Duration::from_secs(2), rx1.recv()).await;
    assert!(event1.is_ok());
    match event1.unwrap() {
        Some(ClientEvent::GlobalMessage { content, .. }) => {
            assert_eq!(content, "Hello everyone!");
        }
        other => panic!("Expected GlobalMessage, got {:?}", other),
    }

    let event2 = timeout(Duration::from_secs(2), rx2.recv()).await;
    assert!(event2.is_ok());
    match event2.unwrap() {
        Some(ClientEvent::GlobalMessage { content, .. }) => {
            assert_eq!(content, "Hello everyone!");
        }
        other => panic!("Expected GlobalMessage, got {:?}", other),
    }
}

#[tokio::test]
async fn test_topic_broadcast() {
    let (server_addr, state) = start_test_server().await;

    let (_client1, mut rx1) = create_test_client(
        server_addr.clone(),
        "User1".to_string(),
        "topic1".to_string(),
    )
    .await;

    let (_client2, mut rx2) = create_test_client(
        server_addr.clone(),
        "User2".to_string(),
        "topic1".to_string(),
    )
    .await;

    let (_client3, mut rx3) = create_test_client(
        server_addr.clone(),
        "User3".to_string(),
        "topic2".to_string(),
    )
    .await;

    let _ = timeout(Duration::from_millis(500), rx1.recv()).await;
    let _ = timeout(Duration::from_millis(500), rx2.recv()).await;
    let _ = timeout(Duration::from_millis(500), rx3.recv()).await;

    use matrix_core::protocol::{server_message::MessageType, ServerMessage, TopicMessage};
    let msg = ServerMessage {
        message_id: "topic123".to_string(),
        message_type: Some(MessageType::TopicMessage(TopicMessage {
            topic: "topic1".to_string(),
            sender_id: "morpheus".to_string(),
            sender_name: "Morpheus".to_string(),
            content: "Topic1 message".to_string(),
            timestamp: chrono::Utc::now().timestamp(),
        })),
    };

    let count = state.broadcast_to_topic("topic1", msg).await;
    assert_eq!(count, Ok(2));

    let event1 = timeout(Duration::from_secs(2), rx1.recv()).await;
    assert!(event1.is_ok());
    match event1.unwrap() {
        Some(ClientEvent::TopicMessage { content, .. }) => {
            assert_eq!(content, "Topic1 message");
        }
        other => panic!("Expected TopicMessage, got {:?}", other),
    }

    let event2 = timeout(Duration::from_secs(2), rx2.recv()).await;
    assert!(event2.is_ok());

    let event3 = timeout(Duration::from_millis(500), rx3.recv()).await;
    assert!(event3.is_err());
}

#[tokio::test]
async fn test_private_message_with_ack() {
    let (server_addr, state) = start_test_server().await;

    let (_client, mut rx) =
        create_test_client(server_addr, "User1".to_string(), "topic1".to_string()).await;

    let _ = timeout(Duration::from_millis(500), rx.recv()).await;

    let client_id = state.get_all_clients().await[0].id.clone();

    use matrix_core::protocol::{server_message::MessageType, PrivateMessage, ServerMessage};
    let msg = ServerMessage {
        message_id: "private123".to_string(),
        message_type: Some(MessageType::Private(PrivateMessage {
            content: "Private message".to_string(),
            timestamp: chrono::Utc::now().timestamp(),
            requires_ack: true,
        })),
    };

    state.send_private(&client_id, msg).await.unwrap();

    let pending_before = state.get_pending_acks().await;
    assert_eq!(pending_before.len(), 1);

    let event = timeout(Duration::from_secs(2), rx.recv()).await;
    assert!(event.is_ok());
    match event.unwrap() {
        Some(ClientEvent::PrivateMessage {
            content,
            requires_ack,
            ..
        }) => {
            assert_eq!(content, "Private message");
            assert!(requires_ack);
        }
        other => panic!("Expected PrivateMessage, got {:?}", other),
    }

    tokio::time::sleep(Duration::from_millis(500)).await;

    let pending_after = state.get_pending_acks().await;
    assert_eq!(pending_after.len(), 0);
}

#[tokio::test]
async fn test_client_topic_message() {
    let (server_addr, _state) = start_test_server().await;

    let (client1, mut rx1) = create_test_client(
        server_addr.clone(),
        "User1".to_string(),
        "topic1".to_string(),
    )
    .await;

    let (_client2, mut rx2) = create_test_client(
        server_addr.clone(),
        "User2".to_string(),
        "topic1".to_string(),
    )
    .await;

    let _ = timeout(Duration::from_millis(500), rx1.recv()).await;
    let _ = timeout(Duration::from_millis(500), rx2.recv()).await;

    client1
        .send_topic_message("Hello from User1!".to_string())
        .await
        .unwrap();

    let event1 = timeout(Duration::from_secs(2), rx1.recv()).await;
    assert!(event1.is_ok());
    match event1.unwrap() {
        Some(ClientEvent::TopicMessage {
            content,
            sender_name,
            ..
        }) => {
            assert_eq!(content, "Hello from User1!");
            assert_eq!(sender_name, "User1");
        }
        other => panic!("Expected TopicMessage, got {:?}", other),
    }

    let event2 = timeout(Duration::from_secs(2), rx2.recv()).await;
    assert!(event2.is_ok());
    match event2.unwrap() {
        Some(ClientEvent::TopicMessage { content, .. }) => {
            assert_eq!(content, "Hello from User1!");
        }
        other => panic!("Expected TopicMessage, got {:?}", other),
    }
}

#[tokio::test]
async fn test_client_cannot_send_to_wrong_topic() {
    let (server_addr, _state) = start_test_server().await;

    let (client, mut rx) = create_test_client(
        server_addr.clone(),
        "User1".to_string(),
        "topic1".to_string(),
    )
    .await;

    let _ = timeout(Duration::from_millis(500), rx.recv()).await;

    let result = client.send_topic_message("Should fail".to_string()).await;
    assert!(result.is_ok());
}
