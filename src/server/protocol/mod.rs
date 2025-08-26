//! Protocol command and response types for beanstalkd implementation.
//!
//! This module provides the core protocol parsing and serialization functionality
//! for the beanstalkd message queue protocol.

mod command;
mod parser;
mod response;
//mod server;

// Re-export the main types for public API
pub use command::{Command, CommandError};
pub use response::{Response, ResponseError};

/// Parses a single ASCII protocol line (and optional body) into a Command.
///
/// For multi-line commands (like `put`), pass the body as `Some(&[u8])`.
/// Returns a Command on success, or a Response error on failure.
///
/// # Examples
///
/// ```rust
/// use rust_beanstalkd::protocol::{parse_command, Command, Response};
///
/// // Simple command
/// let cmd = parse_command("stats", None).unwrap();
/// assert!(matches!(cmd, Command::Stats));
///
/// // Command with arguments
/// let cmd = parse_command("use default", None).unwrap();
/// assert!(matches!(cmd, Command::Use { tube } if tube == "default"));
///
/// // Command with body
/// let data = b"hello world";
/// let cmd = parse_command("put 1024 0 60 11", Some(data)).unwrap();
/// assert!(matches!(cmd, Command::Put { .. }));
/// ```
pub fn parse_command(line: &str, body: Option<&[u8]>) -> Result<Command, CommandError> {
    Command::parse_protocol(line, body)
}

pub fn parse_response(line: &str, body: Option<&[u8]>) -> Result<Response, ResponseError> {
    response::parse_response(line, body)
}
