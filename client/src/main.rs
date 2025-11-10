use anyhow::Result;
use std::fs::OpenOptions;
use tokio::sync::mpsc;
use tracing_subscriber;

use matrix_core::client::ClientState;

mod ui;

#[tokio::main]
async fn main() -> Result<()> {
    let log_file = OpenOptions::new()
        .create(true)
        .append(true)
        .open("matrix-client.log")?;

    tracing_subscriber::fmt()
        .with_writer(std::sync::Mutex::new(log_file))
        .with_ansi(false)
        .init();

    let args: Vec<String> = std::env::args().collect();

    if args.len() < 4 {
        eprintln!("Usage: {} <server_address> <client_name> <topic>", args[0]);
        eprintln!("Example: {} http://127.0.0.1:50051 Neo resistance", args[0]);
        std::process::exit(1);
    }

    let server_addr = args[1].clone();
    let client_name = args[2].clone();
    let topic = args[3].clone();

    tracing::info!("Connecting to Matrix server at {}", server_addr);

    let (event_tx, event_rx) = mpsc::unbounded_channel();

    let client_state = ClientState::new(server_addr, client_name, topic, event_tx).await?;

    let client_clone = client_state.clone();
    tokio::spawn(async move {
        if let Err(e) = client_clone.listen_topic().await {
            tracing::error!("Error listening to topic: {}", e);
        }
    });

    ui::run_ui(client_state, event_rx).await?;

    Ok(())
}
