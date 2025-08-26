//! Beanstalkd server implementation with tokio support.

use super::command_handler::CommandHandler;
use super::connection::Connection;
use super::error::ServerError;
use super::server_state::ServerState;
use std::sync::Arc;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Mutex;

/// The main beanstalkd server.
pub struct BeanstalkdServer {
    state: Arc<ServerState>,
    next_connection_id: Mutex<u64>,
}

impl BeanstalkdServer {
    /// Creates a new server instance.
    pub fn new() -> Self {
        Self {
            state: Arc::new(ServerState::new()),
            next_connection_id: Mutex::new(1),
        }
    }

    /// Starts the server on the given address.
    pub async fn run(&self, addr: &str) -> Result<(), ServerError> {
        let listener = TcpListener::bind(addr).await.map_err(ServerError::Io)?;

        println!("Beanstalkd server listening on {}", addr);

        loop {
            match listener.accept().await {
                Ok((stream, addr)) => {
                    println!("New connection from {}", addr);

                    let connection_id = {
                        let mut id = self.next_connection_id.lock().await;
                        let current = *id;
                        *id += 1;
                        current
                    };

                    let state = self.state.clone();

                    // Spawn a task to handle this connection
                    tokio::spawn(async move {
                        if let Err(e) = Self::handle_connection(state, connection_id, stream).await
                        {
                            eprintln!("Connection {} error: {}", connection_id, e);
                        }
                        println!("Connection {} closed", connection_id);
                    });
                }
                Err(e) => {
                    eprintln!("Failed to accept connection: {}", e);
                }
            }
        }
    }

    /// Handles a single client connection.
    async fn handle_connection(
        state: Arc<ServerState>,
        connection_id: u64,
        stream: TcpStream,
    ) -> Result<(), ServerError> {
        // Register connection with server state
        state.add_connection(connection_id).await;

        let mut connection = Connection::new(stream);
        let command_handler = CommandHandler::new(state.clone(), connection_id);

        loop {
            // Read next command
            match connection.read_command().await? {
                Some(command) => {
                    // Handle command and get response
                    let response = command_handler.handle_command(command).await;

                    // Send response
                    connection.send_response(&response).await?;

                    // Check if client wants to quit
                    if matches!(response, super::protocol::Response::Quit) {
                        break;
                    }
                }
                None => {
                    // Connection closed by client
                    break;
                }
            }
        }

        // Unregister connection
        state.remove_connection(connection_id).await;
        Ok(())
    }

    /// Gets a reference to the server state (useful for testing).
    pub fn state(&self) -> &Arc<ServerState> {
        &self.state
    }
}

impl Default for BeanstalkdServer {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;
    use tokio::time::{Duration, timeout};

    #[tokio::test]
    async fn test_server_basic_commands() {
        let server = BeanstalkdServer::new();

        // Start server in background
        let server_handle = tokio::spawn(async move { server.run("127.0.0.1:0").await });

        // Give server time to start
        tokio::time::sleep(Duration::from_millis(100)).await;

        // Note: This test would need the actual port from the listener
        // For a real test, we'd need to modify the server to return the bound address

        server_handle.abort();
    }
}
