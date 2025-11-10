use anyhow::Result;
use crossterm::{
    event::{self, Event, KeyCode},
    execute,
    terminal::{disable_raw_mode, enable_raw_mode, EnterAlternateScreen, LeaveAlternateScreen},
};
use ratatui::{
    backend::CrosstermBackend,
    layout::{Constraint, Direction, Layout},
    style::{Color, Style},
    text::{Line, Span},
    widgets::{Block, Borders, List, ListItem, Paragraph},
    Terminal,
};
use std::io;
use std::sync::Arc;
use tokio::sync::mpsc;
use uuid::Uuid;

use matrix_core::protocol::{
    server_message::MessageType, GlobalMessage, PrivateMessage, ServerMessage, TopicMessage,
};
use matrix_core::server::{ClientMessageEvent, ServerState};

enum InputMode {
    Normal,
    Command,
}

struct App {
    state: Arc<ServerState>,
    input: String,
    input_mode: InputMode,
    messages: Vec<String>,
    client_msg_rx: mpsc::UnboundedReceiver<ClientMessageEvent>,
}

impl App {
    fn new(
        state: Arc<ServerState>,
        client_msg_rx: mpsc::UnboundedReceiver<ClientMessageEvent>,
    ) -> Self {
        Self {
            state,
            input: String::new(),
            input_mode: InputMode::Normal,
            messages: vec![
                "Matrix Server - Morpheus Console".to_string(),
                "Commands:".to_string(),
                "  /list [topic] - Show online clients".to_string(),
                "  /global <message> - Broadcast to all".to_string(),
                "  /topic <topic> <message> - Send to topic".to_string(),
                "  /private <client_id> <message> - Send private message".to_string(),
                "  /help - Show this help".to_string(),
                "  /quit - Exit".to_string(),
                "".to_string(),
                "Press 'i' to enter command mode, ESC to exit command mode".to_string(),
                "".to_string(),
            ],
            client_msg_rx,
        }
    }

    fn add_message(&mut self, msg: String) {
        self.messages.push(msg);
        // Auto-scroll to bottom
        if self.messages.len() > 100 {
            self.messages.remove(0);
        }
    }

    async fn handle_command(&mut self) {
        let command = self.input.trim().to_string();
        self.input.clear();

        if command.is_empty() {
            return;
        }

        self.add_message(format!("> {}", command));

        let parts: Vec<&str> = command.split_whitespace().collect();
        if parts.is_empty() {
            return;
        }

        match parts[0] {
            "/list" => {
                if parts.len() > 1 {
                    let topic = parts[1];
                    let clients = self.state.get_clients_in_topic(topic).await;
                    self.add_message(format!("Clients in topic '{}': {}", topic, clients.len()));
                    for client in clients {
                        self.add_message(format!("  - {} ({})", client.name, client.id));
                    }
                } else {
                    let clients = self.state.get_all_clients().await;
                    self.add_message(format!("All online clients: {}", clients.len()));
                    let topics = self.state.get_all_topics().await;
                    for topic in topics {
                        self.add_message(format!(
                            "Topic '{}': {} clients",
                            topic.name,
                            topic.clients.len()
                        ));
                        let topic_clients = self.state.get_clients_in_topic(&topic.name).await;
                        for client in topic_clients {
                            self.add_message(format!("  - {} ({})", client.name, client.id));
                        }
                    }
                }
            }
            "/global" => {
                if parts.len() < 2 {
                    self.add_message("Usage: /global <message>".to_string());
                    return;
                }
                let message = parts[1..].join(" ");
                let msg = ServerMessage {
                    message_id: Uuid::new_v4().to_string(),
                    message_type: Some(MessageType::Global(GlobalMessage {
                        content: message.clone(),
                        timestamp: chrono::Utc::now().timestamp(),
                    })),
                };
                let count = self.state.broadcast_global(msg).await;
                self.add_message(format!("Global message sent to {} clients", count));
            }
            "/topic" => {
                if parts.len() < 3 {
                    self.add_message("Usage: /topic <topic> <message>".to_string());
                    return;
                }
                let topic = parts[1];
                let message = parts[2..].join(" ");
                let msg = ServerMessage {
                    message_id: Uuid::new_v4().to_string(),
                    message_type: Some(MessageType::TopicMessage(TopicMessage {
                        topic: topic.to_string(),
                        sender_id: "morpheus".to_string(),
                        sender_name: "Morpheus".to_string(),
                        content: message.clone(),
                        timestamp: chrono::Utc::now().timestamp(),
                    })),
                };
                match self.state.broadcast_to_topic(topic, msg).await {
                    Ok(count) => self.add_message(format!(
                        "Topic message sent to {} clients in '{}'",
                        count, topic
                    )),
                    Err(e) => self.add_message(format!("Error: {}", e)),
                };
            }
            "/private" => {
                if parts.len() < 3 {
                    self.add_message("Usage: /private <client_id> <message>".to_string());
                    return;
                }
                let client_id = parts[1];
                let message = parts[2..].join(" ");
                let msg = ServerMessage {
                    message_id: Uuid::new_v4().to_string(),
                    message_type: Some(MessageType::Private(PrivateMessage {
                        content: message.clone(),
                        timestamp: chrono::Utc::now().timestamp(),
                        requires_ack: true,
                    })),
                };
                match self.state.send_private(client_id, msg).await {
                    Ok(_) => self.add_message(format!("Private message sent to {}", client_id)),
                    Err(e) => self.add_message(format!("Error: {}", e)),
                }
            }
            "/help" => {
                self.add_message("Commands:".to_string());
                self.add_message("  /list [topic] - Show online clients".to_string());
                self.add_message("  /global <message> - Broadcast to all".to_string());
                self.add_message("  /topic <topic> <message> - Send to topic".to_string());
                self.add_message(
                    "  /private <client_id> <message> - Send private message".to_string(),
                );
                self.add_message("  /help - Show this help".to_string());
                self.add_message("  /quit - Exit".to_string());
            }
            "/quit" => {
                // Will be handled in main loop
            }
            _ => {
                self.add_message(format!(
                    "Unknown command: {}. Type /help for commands.",
                    parts[0]
                ));
            }
        }
    }

    fn check_client_messages(&mut self) {
        while let Ok(msg) = self.client_msg_rx.try_recv() {
            match msg {
                ClientMessageEvent::TopicMessage {
                    topic,
                    client_id,
                    client_name,
                    content,
                } => {
                    self.add_message(format!(
                        "[Topic:{}] {} ({}): {}",
                        topic, client_name, client_id, content
                    ));
                }
                ClientMessageEvent::PrivateReply {
                    client_id,
                    client_name,
                    content,
                } => {
                    self.add_message(format!(
                        "[Private] {} ({}): {}",
                        client_name, client_id, content
                    ));
                }
                ClientMessageEvent::ClientJoined {
                    client_id,
                    client_name,
                    topic,
                } => {
                    self.add_message(format!(
                        "[System] {} ({}) joined topic '{}'",
                        client_name, client_id, topic
                    ));
                }
                ClientMessageEvent::ClientLeft {
                    client_id,
                    client_name,
                } => {
                    self.add_message(format!(
                        "[System] {} ({}) disconnected",
                        client_name, client_id
                    ));
                }
            }
        }
    }
}

pub async fn run_ui(
    state: Arc<ServerState>,
    client_msg_rx: mpsc::UnboundedReceiver<ClientMessageEvent>,
) -> Result<()> {
    enable_raw_mode()?;
    let mut stdout = io::stdout();
    execute!(stdout, EnterAlternateScreen)?;
    let backend = CrosstermBackend::new(stdout);
    let mut terminal = Terminal::new(backend)?;

    let mut app = App::new(state, client_msg_rx);

    let result = run_app(&mut terminal, &mut app).await;

    disable_raw_mode()?;
    execute!(terminal.backend_mut(), LeaveAlternateScreen)?;
    terminal.show_cursor()?;

    result
}

async fn run_app<B: ratatui::backend::Backend>(
    terminal: &mut Terminal<B>,
    app: &mut App,
) -> Result<()> {
    loop {
        app.check_client_messages();

        terminal.draw(|f| {
            let chunks = Layout::default()
                .direction(Direction::Vertical)
                .constraints([
                    Constraint::Min(5),    // Messages
                    Constraint::Length(3), // Input
                    Constraint::Length(3), // Status
                ])
                .split(f.size());

            let messages: Vec<ListItem> = app
                .messages
                .iter()
                .map(|m| {
                    let style = if m.starts_with("[System]") {
                        Style::default().fg(Color::Yellow)
                    } else if m.starts_with("[Topic:") {
                        Style::default().fg(Color::Cyan)
                    } else if m.starts_with("[Private]") {
                        Style::default().fg(Color::Magenta)
                    } else if m.starts_with(">") {
                        Style::default().fg(Color::Green)
                    } else {
                        Style::default()
                    };
                    ListItem::new(Line::from(Span::styled(m.clone(), style)))
                })
                .collect();

            let messages_widget =
                List::new(messages).block(Block::default().borders(Borders::ALL).title("Messages"));
            f.render_widget(messages_widget, chunks[0]);

            let input_style = match app.input_mode {
                InputMode::Normal => Style::default(),
                InputMode::Command => Style::default().fg(Color::Yellow),
            };
            let input = Paragraph::new(app.input.as_str()).style(input_style).block(
                Block::default()
                    .borders(Borders::ALL)
                    .title("Input (Press 'i' to enter command, ESC to cancel)"),
            );
            f.render_widget(input, chunks[1]);

            let status_text = match app.input_mode {
                InputMode::Normal => "Normal Mode - Press 'i' to enter command, 'q' to quit",
                InputMode::Command => "Command Mode - Type command and press Enter, ESC to cancel",
            };
            let status = Paragraph::new(status_text)
                .block(Block::default().borders(Borders::ALL).title("Status"));
            f.render_widget(status, chunks[2]);

            if matches!(app.input_mode, InputMode::Command) {
                f.set_cursor(chunks[1].x + app.input.len() as u16 + 1, chunks[1].y + 1);
            }
        })?;

        if event::poll(std::time::Duration::from_millis(100))? {
            if let Event::Key(key) = event::read()? {
                match app.input_mode {
                    InputMode::Normal => match key.code {
                        KeyCode::Char('q') => {
                            return Ok(());
                        }
                        KeyCode::Char('i') => {
                            app.input_mode = InputMode::Command;
                        }
                        _ => {}
                    },
                    InputMode::Command => match key.code {
                        KeyCode::Enter => {
                            app.handle_command().await;
                            app.input_mode = InputMode::Normal;
                            if app.messages.last().map(|s| s.as_str()) == Some("> /quit") {
                                return Ok(());
                            }
                        }
                        KeyCode::Char(c) => {
                            app.input.push(c);
                        }
                        KeyCode::Backspace => {
                            app.input.pop();
                        }
                        KeyCode::Esc => {
                            app.input.clear();
                            app.input_mode = InputMode::Normal;
                        }
                        _ => {}
                    },
                }
            }
        }
    }
}
