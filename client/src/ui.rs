use anyhow::Result;
use crossterm::{
    event::{self, Event, KeyCode},
    execute,
    terminal::{disable_raw_mode, enable_raw_mode, EnterAlternateScreen, LeaveAlternateScreen},
};
use ratatui::{
    backend::CrosstermBackend,
    layout::{Constraint, Direction, Layout},
    style::{Color, Modifier, Style},
    text::{Line, Span},
    widgets::{Block, Borders, List, ListItem, Paragraph},
    Terminal,
};
use std::io;
use std::sync::Arc;
use tokio::sync::mpsc;

use matrix_core::client::{ClientEvent, ClientState};

enum InputMode {
    Normal,
    Typing,
}

struct App {
    client_state: Arc<ClientState>,
    input: String,
    input_mode: InputMode,
    messages: Vec<String>,
    event_rx: mpsc::UnboundedReceiver<ClientEvent>,
    connected: bool,
}

impl App {
    fn new(client_state: Arc<ClientState>, event_rx: mpsc::UnboundedReceiver<ClientEvent>) -> Self {
        let client_name = client_state.get_client_name().to_string();
        let topic = client_state.get_topic().to_string();

        Self {
            client_state,
            input: String::new(),
            input_mode: InputMode::Normal,
            messages: vec![
                format!("Matrix Client - Welcome {}", client_name),
                format!("Topic: {}", topic),
                "".to_string(),
                "Commands:".to_string(),
                "  Type message and press Enter to send to topic".to_string(),
                "  /reply <message> - Reply privately to Morpheus".to_string(),
                "  /quit - Exit".to_string(),
                "".to_string(),
                "Press 'i' to start typing, ESC to cancel".to_string(),
                "".to_string(),
            ],
            event_rx,
            connected: false,
        }
    }

    fn add_message(&mut self, msg: String) {
        self.messages.push(msg);
        if self.messages.len() > 100 {
            self.messages.remove(0);
        }
    }

    async fn handle_input(&mut self) {
        let input = self.input.trim().to_string();
        self.input.clear();

        if input.is_empty() {
            return;
        }

        self.add_message(format!("> {}", input));

        if input.starts_with("/") {
            let parts: Vec<&str> = input.split_whitespace().collect();
            match parts[0] {
                "/reply" => {
                    if parts.len() < 2 {
                        self.add_message("[Error] Usage: /reply <message>".to_string());
                        return;
                    }
                    let message = parts[1..].join(" ");
                    match self.client_state.reply_to_morpheus(message).await {
                        Ok(_) => self.add_message("[System] Reply sent to Morpheus".to_string()),
                        Err(e) => self.add_message(format!("[Error] {}", e)),
                    }
                }
                "/quit" => {
                    // Will be handled in main loop
                }
                _ => {
                    self.add_message(format!("[Error] Unknown command: {}", parts[0]));
                }
            }
        } else {
            match self.client_state.send_topic_message(input).await {
                Ok(_) => {}
                Err(e) => self.add_message(format!("[Error] Failed to send: {}", e)),
            }
        }
    }

    fn check_events(&mut self) {
        while let Ok(event) = self.event_rx.try_recv() {
            match event {
                ClientEvent::Connected => {
                    self.connected = true;
                    self.add_message("[System] Connected to server".to_string());
                }
                ClientEvent::Disconnected => {
                    self.connected = false;
                    self.add_message("[System] Disconnected from server".to_string());
                }
                ClientEvent::GlobalMessage { content, timestamp } => {
                    let time = chrono::DateTime::from_timestamp(timestamp, 0)
                        .map(|dt| dt.format("%H:%M:%S").to_string())
                        .unwrap_or_else(|| "??:??:??".to_string());
                    self.add_message(format!("[{}] [GLOBAL] Morpheus: {}", time, content));
                }
                ClientEvent::TopicMessage {
                    topic,
                    sender_name,
                    content,
                    timestamp,
                } => {
                    let time = chrono::DateTime::from_timestamp(timestamp, 0)
                        .map(|dt| dt.format("%H:%M:%S").to_string())
                        .unwrap_or_else(|| "??:??:??".to_string());
                    self.add_message(format!(
                        "[{}] [{}] {}: {}",
                        time, topic, sender_name, content
                    ));
                }
                ClientEvent::PrivateMessage {
                    content, timestamp, ..
                } => {
                    let time = chrono::DateTime::from_timestamp(timestamp, 0)
                        .map(|dt| dt.format("%H:%M:%S").to_string())
                        .unwrap_or_else(|| "??:??:??".to_string());
                    self.add_message(format!("[{}] [PRIVATE] Morpheus: {}", time, content));
                    self.add_message("[System] Use /reply to respond".to_string());
                }
                ClientEvent::Error(err) => {
                    self.add_message(format!("[Error] {}", err));
                }
            }
        }
    }
}

pub async fn run_ui(
    client_state: Arc<ClientState>,
    event_rx: mpsc::UnboundedReceiver<ClientEvent>,
) -> Result<()> {
    enable_raw_mode()?;
    let mut stdout = io::stdout();
    execute!(stdout, EnterAlternateScreen)?;
    let backend = CrosstermBackend::new(stdout);
    let mut terminal = Terminal::new(backend)?;

    let mut app = App::new(client_state, event_rx);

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
        app.check_events();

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
                    let style = if m.contains("[GLOBAL]") {
                        Style::default()
                            .fg(Color::Yellow)
                            .add_modifier(Modifier::BOLD)
                    } else if m.contains("[PRIVATE]") {
                        Style::default()
                            .fg(Color::Magenta)
                            .add_modifier(Modifier::BOLD)
                    } else if m.contains("[System]") {
                        Style::default().fg(Color::Green)
                    } else if m.contains("[Error]") {
                        Style::default().fg(Color::Red)
                    } else if m.starts_with(">") {
                        Style::default().fg(Color::Cyan)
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
                InputMode::Typing => Style::default().fg(Color::Yellow),
            };
            let input = Paragraph::new(app.input.as_str()).style(input_style).block(
                Block::default()
                    .borders(Borders::ALL)
                    .title("Input (Press 'i' to type, ESC to cancel)"),
            );
            f.render_widget(input, chunks[1]);

            let connection_status = if app.connected {
                "Connected"
            } else {
                "Connecting..."
            };
            let status_text = format!(
                "{} | Mode: {} | Topic: {} | Press 'q' to quit",
                connection_status,
                match app.input_mode {
                    InputMode::Normal => "Normal",
                    InputMode::Typing => "Typing",
                },
                app.client_state.get_topic()
            );
            let status = Paragraph::new(status_text)
                .block(Block::default().borders(Borders::ALL).title("Status"));
            f.render_widget(status, chunks[2]);

            if matches!(app.input_mode, InputMode::Typing) {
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
                            app.input_mode = InputMode::Typing;
                        }
                        _ => {}
                    },
                    InputMode::Typing => match key.code {
                        KeyCode::Enter => {
                            app.handle_input().await;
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
