//! Connection and ConnectionState definitions for beanstalkd implementation.
//!
//! This module defines the state and metadata for each client connection.

use super::error::ServerError;
use super::protocol::{Command, Response, parse_command};
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader};

/// Handles the low-level connection protocol - reading commands and sending responses
#[derive(Debug)]
pub struct Connection<S> {
    reader: BufReader<tokio::io::ReadHalf<S>>,
    writer: tokio::io::WriteHalf<S>,
    line_buffer: String,
}

impl<S> Connection<S>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    pub fn new(stream: S) -> Self {
        let (reader, writer) = tokio::io::split(stream);
        Self {
            reader: BufReader::new(reader),
            writer,
            line_buffer: String::new(),
        }
    }

    /// Read the next command from the connection
    pub async fn read_command(&mut self) -> Result<Option<Command>, ServerError> {
        loop {
            self.line_buffer.clear();

            // Read command line
            match self.reader.read_line(&mut self.line_buffer).await {
                Ok(0) => return Ok(None), // Connection closed
                Ok(_) => {}
                Err(e) => return Err(ServerError::Io(e)),
            }

            let line = self.line_buffer.trim_end().to_string();
            if line.is_empty() {
                continue; // Skip empty lines and try again
            }

            // Parse command and read body if needed
            return self.parse_command_with_body(&line).await.map(Some);
        }
    }

    /// Send a response back to the client
    pub async fn send_response(&mut self, response: &Response) -> Result<(), ServerError> {
        let response_bytes = response.to_bytes();
        self.writer
            .write_all(&response_bytes)
            .await
            .map_err(ServerError::Io)
    }

    /// Parse command and read body if the command requires it
    async fn parse_command_with_body(&mut self, line: &str) -> Result<Command, ServerError> {
        // Check if this command needs a body (currently only PUT)
        let parts: Vec<&str> = line.split_whitespace().collect();
        if !parts.is_empty() && parts[0].eq_ignore_ascii_case("put") && parts.len() == 5 {
            // Parse the byte count
            if let Ok(bytes) = parts[4].parse::<usize>() {
                // Read the body
                let mut body = vec![0u8; bytes];
                self.reader
                    .read_exact(&mut body)
                    .await
                    .map_err(ServerError::Io)?;

                // Read the trailing \r\n
                let mut crlf = [0u8; 2];
                self.reader
                    .read_exact(&mut crlf)
                    .await
                    .map_err(ServerError::Io)?;

                // Parse command with body
                parse_command(line, Some(&body))
                    .map_err(|e| ServerError::Protocol(format!("{}", e)))
            } else {
                Err(ServerError::Protocol(
                    "Invalid byte count in PUT command".to_string(),
                ))
            }
        } else {
            // Parse command without body
            parse_command(line, None).map_err(|e| ServerError::Protocol(format!("{}", e)))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::server::protocol::Command;
    use tokio::io::duplex;

    #[tokio::test]
    async fn test_read_simple_command() {
        let (client, server) = duplex(1024);
        let mut connection = Connection::new(server);

        // Send a simple command
        tokio::spawn(async move {
            use tokio::io::AsyncWriteExt;
            let mut client = client;
            client.write_all(b"use test-tube\r\n").await.unwrap();
        });

        let command = connection.read_command().await.unwrap().unwrap();
        assert!(matches!(command, Command::Use { tube } if tube == "test-tube"));
    }

    #[tokio::test]
    async fn test_read_put_command_with_body() {
        let (client, server) = duplex(1024);
        let mut connection = Connection::new(server);

        // Send a PUT command with body
        tokio::spawn(async move {
            use tokio::io::AsyncWriteExt;
            let mut client = client;
            client
                .write_all(b"put 1024 0 60 5\r\nhello\r\n")
                .await
                .unwrap();
        });

        let command = connection.read_command().await.unwrap().unwrap();
        if let Command::Put {
            pri,
            delay,
            ttr,
            bytes,
            data,
        } = command
        {
            assert_eq!(pri, 1024);
            assert_eq!(delay, 0);
            assert_eq!(ttr, 60);
            assert_eq!(bytes, 5);
            assert_eq!(data, b"hello");
        } else {
            panic!("Expected PUT command");
        }
    }

    #[tokio::test]
    async fn test_skip_empty_lines() {
        let (client, server) = duplex(1024);
        let mut connection = Connection::new(server);

        // Send empty lines followed by a command
        tokio::spawn(async move {
            use tokio::io::AsyncWriteExt;
            let mut client = client;
            client
                .write_all(b"\r\n\r\nuse test-tube\r\n")
                .await
                .unwrap();
        });

        let command = connection.read_command().await.unwrap().unwrap();
        assert!(matches!(command, Command::Use { tube } if tube == "test-tube"));
    }
}
