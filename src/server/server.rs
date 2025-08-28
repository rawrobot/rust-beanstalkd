//! Beanstalkd server implementation with tokio support and graceful shutdown.

use super::command_handler::CommandHandler;
use super::connection::Connection;
use super::error::ServerError;
use super::server_state::ServerState;
use super::shutdown::ShutdownManager;
use std::sync::Arc;
use tokio::net::{TcpListener, TcpStream};
use tokio::signal;
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;

/// The main beanstalkd server.
pub struct BeanstalkdServer {
    state: Arc<ServerState>,
    next_connection_id: Mutex<u64>,
    shutdown_manager: ShutdownManager,
}

impl BeanstalkdServer {
    /// Creates a new server instance.
    pub fn new() -> Self {
        Self {
            state: Arc::new(ServerState::new()),
            next_connection_id: Mutex::new(1),
            shutdown_manager: ShutdownManager::new(),
        }
    }

    /// Starts the server on the given address with graceful shutdown support.
    pub async fn run(&mut self, addr: &str) -> Result<(), ServerError> {

        // Start background processor
        let background_task = self
            .state
            .clone()
            .start_background_processor(self.shutdown_manager.token());
        self.shutdown_manager
            .add_task("background_processor".to_string(), background_task);

        let listener = TcpListener::bind(addr).await.map_err(ServerError::Io)?;

        // Handle shutdown signals
        let shutdown_signal = self.setup_shutdown_handler();

        tokio::select! {
            result = self.accept_connections(listener) => {
                if let Err(e) = result {
                    log::error!("Server error: {}", e);
                }
            }
            _ = shutdown_signal => {
                log::info!("Received shutdown signal");
            }
        }

        // Graceful shutdown
        self.shutdown_manager.shutdown().await;

        Ok(())
    }

    /// Sets up signal handlers for graceful shutdown.
    async fn setup_shutdown_handler(&self) -> Result<(), std::io::Error> {
        tokio::select! {
            _ = signal::ctrl_c() => {
                log::info!("Received Ctrl+C");
                Ok(())
            }
            _ = self.wait_for_sigterm() => {
                log::info!("Received SIGTERM");
                Ok(())
            }
        }
    }

    #[cfg(unix)]
    async fn wait_for_sigterm(&self) -> Result<(), std::io::Error> {
        use tokio::signal::unix::{SignalKind, signal};
        let mut sigterm = signal(SignalKind::terminate())?;
        sigterm.recv().await;
        Ok(())
    }

    #[cfg(not(unix))]
    async fn wait_for_sigterm(&self) -> Result<(), std::io::Error> {
        // On non-Unix systems, just wait indefinitely
        std::future::pending().await
    }

    /// Accepts incoming connections with cancellation support.
    async fn accept_connections(&self, listener: TcpListener) -> Result<(), ServerError> {
        let cancellation_token_to_watch = self.shutdown_manager.token();

        loop {
            tokio::select! {
                result = listener.accept() => {
                    match result {
                        Ok((stream, addr)) => {
                            log::info!("New connection from {}", addr);

                            let state = self.state.clone();
                            let cancellation_token = self.shutdown_manager.token();

                            // Spawn a task to handle this connection
                            tokio::spawn(async move {
                                if let Err(e) = Self::handle_connection(
                                    state,
                                    stream,
                                    cancellation_token
                                ).await {
                                    log::error!("Connection error: {}", e);
                                }
                            });
                        }
                        Err(e) => {
                            log::error!("Failed to accept connection: {}", e);
                        }
                    }
                }
                _ = cancellation_token_to_watch.cancelled() => {
                    log::info!("Server accept loop cancelled");
                    break;
                }
            }
        }

        Ok(())
    }

    /// Handles a single client connection with cancellation support.
    async fn handle_connection(
        state: Arc<ServerState>,
        stream: TcpStream,
        cancellation_token: CancellationToken,
    ) -> Result<(), ServerError> {
        // ✅ Let ServerState provide the connection ID
        let connection_id = state.add_new_connection().await;

        let mut connection = Connection::new(stream);
        let command_handler =
            CommandHandler::new(state.clone(), connection_id, cancellation_token.clone());

        loop {
            tokio::select! {
                // Read next command
                result = connection.read_command() => {
                    match result? {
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
                // Check for cancellation
                _ = cancellation_token.cancelled() => {
                    log::info!("Connection {} received cancellation signal", connection_id);
                    break;
                }
            }
        }

        // Cleanup when connection ends
        state.remove_connection(connection_id).await;
        log::info!("Connection {} handler shutting down", connection_id);
        Ok(())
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
    use tokio::time::Duration;

    #[tokio::test]
    async fn test_server_graceful_shutdown() {
        let mut server = BeanstalkdServer::new();
        let cancellation_token = server.shutdown_manager.token();

        // Start server in background
        let server_handle = tokio::spawn(async move { server.run("127.0.0.1:0").await });

        // Give server time to start
        tokio::time::sleep(Duration::from_millis(100)).await;

        // Trigger shutdown
        cancellation_token.cancel();

        // Wait for server to shutdown
        match tokio::time::timeout(Duration::from_secs(5), server_handle).await {
            Ok(result) => {
                assert!(result.is_ok(), "Server should shutdown gracefully");
            }
            Err(_) => {
                panic!("Server shutdown timed out");
            }
        }
    }

    #[tokio::test]
    async fn test_server_basic_startup() {
        let mut server = BeanstalkdServer::new();

        // Start server in background with immediate cancellation
        let cancellation_token = server.shutdown_manager.token();

        let server_handle = tokio::spawn(async move { server.run("127.0.0.1:0").await });

        // Give server time to start
        tokio::time::sleep(Duration::from_millis(50)).await;

        // Cancel immediately
        cancellation_token.cancel();

        // Should shutdown cleanly
        let result = tokio::time::timeout(Duration::from_secs(2), server_handle).await;
        assert!(result.is_ok(), "Server should start and shutdown cleanly");
    }
}
