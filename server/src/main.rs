use anyhow::Result;
use std::fs::OpenOptions;
use tokio::sync::mpsc;
use tonic::transport::Server;
use tracing_subscriber;

use matrix_core::protocol::matrix_service_server::MatrixServiceServer;
use matrix_core::server::{MatrixServiceImpl, ServerState};

mod ui;

#[tokio::main]
async fn main() -> Result<()> {
    let log_file = OpenOptions::new()
        .create(true)
        .append(true)
        .open("matrix-server.log")?;

    tracing_subscriber::fmt()
        .with_writer(std::sync::Mutex::new(log_file))
        .with_ansi(false)
        .init();

    let addr = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "0.0.0.0:50051".to_string())
        .parse()?;

    tracing::info!("Starting Matrix server on {}", addr);

    let state = ServerState::new();

    let (client_msg_tx, client_msg_rx) = mpsc::unbounded_channel();

    let service = MatrixServiceImpl::new(state.clone(), client_msg_tx);

    let grpc_server = Server::builder()
        .add_service(MatrixServiceServer::new(service))
        .serve(addr);

    tokio::spawn(async move {
        if let Err(e) = grpc_server.await {
            tracing::error!("gRPC server error: {}", e);
        }
    });

    ui::run_ui(state, client_msg_rx).await?;

    Ok(())
}
