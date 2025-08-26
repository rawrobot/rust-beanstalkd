//! Command parsing and serialization for beanstalkd protocol.

use super::parser::{ArgumentParser, ParseError};
use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Command-specific errors that can occur during command parsing.
#[derive(Debug, Error, Clone, PartialEq)]
pub enum CommandError {
    #[error("Unknown command: {0}")]
    UnknownCommand(String),

    #[error("Invalid command format")]
    BadFormat,

    #[error("Missing command body")]
    MissingBody,

    #[error("Body size mismatch: expected {expected}, got {actual}")]
    BodySizeMismatch { expected: usize, actual: usize },

    #[error("Parse error: {0}")]
    ParseError(#[from] ParseError),

    #[error("Empty command line")]
    EmptyCommand,
}

/// Represents a parsed command from the client.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", content = "data")]
pub enum Command {
    // Producer commands
    #[serde(rename = "put")]
    Put {
        pri: u32,
        delay: u32,
        ttr: u32,
        bytes: usize,
        #[serde(with = "serde_bytes")]
        data: Vec<u8>,
    },
    #[serde(rename = "use")]
    Use { tube: String },

    // Worker commands
    #[serde(rename = "reserve")]
    Reserve,
    #[serde(rename = "reserve-with-timeout")]
    ReserveWithTimeout { timeout: u32 },
    #[serde(rename = "reserve-job")]
    ReserveJob { id: u64 },
    #[serde(rename = "delete")]
    Delete { id: u64 },
    #[serde(rename = "release")]
    Release { id: u64, pri: u32, delay: u32 },
    #[serde(rename = "bury")]
    Bury { id: u64, pri: u32 },
    #[serde(rename = "touch")]
    Touch { id: u64 },
    #[serde(rename = "watch")]
    Watch { tube: String },
    #[serde(rename = "ignore")]
    Ignore { tube: String },

    // Peek commands
    #[serde(rename = "peek")]
    Peek { id: u64 },
    #[serde(rename = "peek-ready")]
    PeekReady,
    #[serde(rename = "peek-delayed")]
    PeekDelayed,
    #[serde(rename = "peek-buried")]
    PeekBuried,

    // Kick commands
    #[serde(rename = "kick")]
    Kick { bound: u32 },
    #[serde(rename = "kick-job")]
    KickJob { id: u64 },

    // Stats commands
    #[serde(rename = "stats-job")]
    StatsJob { id: u64 },
    #[serde(rename = "stats-tube")]
    StatsTube { tube: String },
    #[serde(rename = "stats")]
    Stats,
    #[serde(rename = "list-tubes")]
    ListTubes,
    #[serde(rename = "list-tube-used")]
    ListTubeUsed,
    #[serde(rename = "list-tubes-watched")]
    ListTubesWatched,

    // Other commands
    #[serde(rename = "quit")]
    Quit,
    #[serde(rename = "pause-tube")]
    PauseTube { tube: String, delay: u32 },
}

impl Command {
    // Keep only the complex parsing function
    fn parse_put(line: &str, body: Option<&[u8]>) -> Result<Command, CommandError> {
        let mut parser = ArgumentParser::new(line);
        let (pri, delay, ttr, bytes): (u32, u32, u32, usize) = parser.next_tuple4()?;
        parser.finish()?;

        let data = match body {
            Some(b) if b.len() == bytes => b.to_vec(),
            Some(b) => {
                return Err(CommandError::BodySizeMismatch {
                    expected: bytes,
                    actual: b.len(),
                });
            }
            None => return Err(CommandError::MissingBody),
        };

        Ok(Command::Put {
            pri,
            delay,
            ttr,
            bytes,
            data,
        })
    }

    /// Parses a single ASCII protocol line (and optional body) into a Command.
    pub fn parse_protocol(line: &str, body: Option<&[u8]>) -> Result<Command, CommandError> {
        let mut parts = line.trim_end().split_whitespace();
        let cmd = match parts.next() {
            Some(s) => s.to_ascii_lowercase(),
            None => return Err(CommandError::EmptyCommand),
        };

        match cmd.as_str() {
            "bury" => ArgumentParser::parse_two_args(line, |id, pri| Command::Bury { id, pri }),
            "delete" => ArgumentParser::parse_single_u64(line, |id| Command::Delete { id }),
            "ignore" => ArgumentParser::parse_single_string(line, |tube| Command::Ignore { tube }),
            "kick" => ArgumentParser::parse_single_u32(line, |bound| Command::Kick { bound }),
            "kick-job" => ArgumentParser::parse_single_u64(line, |id| Command::KickJob { id }),
            "list-tube-used" => ArgumentParser::parse_no_args(line, Command::ListTubeUsed),
            "list-tubes" => ArgumentParser::parse_no_args(line, Command::ListTubes),
            "list-tubes-watched" => ArgumentParser::parse_no_args(line, Command::ListTubesWatched),
            "pause-tube" => ArgumentParser::parse_two_args(line, |tube: String, delay| {
                Command::PauseTube { tube, delay }
            }),
            "peek" => ArgumentParser::parse_single_u64(line, |id| Command::Peek { id }),
            "peek-buried" => ArgumentParser::parse_no_args(line, Command::PeekBuried),
            "peek-delayed" => ArgumentParser::parse_no_args(line, Command::PeekDelayed),
            "peek-ready" => ArgumentParser::parse_no_args(line, Command::PeekReady),
            "put" => Self::parse_put(line, body),
            "quit" => ArgumentParser::parse_no_args(line, Command::Quit),
            "release" => ArgumentParser::parse_three_args(line, |id, pri, delay| {
                Command::Release { id, pri, delay }
            }),
            "reserve" => ArgumentParser::parse_no_args(line, Command::Reserve),
            "reserve-job" => {
                ArgumentParser::parse_single_u64(line, |id| Command::ReserveJob { id })
            }
            "reserve-with-timeout" => ArgumentParser::parse_single_u32(line, |timeout| {
                Command::ReserveWithTimeout { timeout }
            }),
            "stats" => ArgumentParser::parse_no_args(line, Command::Stats),
            "stats-job" => ArgumentParser::parse_single_u64(line, |id| Command::StatsJob { id }),
            "stats-tube" => {
                ArgumentParser::parse_single_string(line, |tube| Command::StatsTube { tube })
            }
            "touch" => ArgumentParser::parse_single_u64(line, |id| Command::Touch { id }),
            "use" => ArgumentParser::parse_single_string(line, |tube| Command::Use { tube }),
            "watch" => ArgumentParser::parse_single_string(line, |tube| Command::Watch { tube }),
            _ => Err(CommandError::UnknownCommand(cmd)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_put_command() {
        let data = b"hello world";
        let cmd = Command::parse_protocol("put 1024 0 60 11", Some(data)).unwrap();

        if let Command::Put {
            pri,
            delay,
            ttr,
            bytes,
            data,
        } = cmd
        {
            assert_eq!(pri, 1024);
            assert_eq!(delay, 0);
            assert_eq!(ttr, 60);
            assert_eq!(bytes, 11);
            assert_eq!(data, b"hello world");
        } else {
            panic!("Expected Put command");
        }
    }

    #[test]
    fn test_parse_put_command_wrong_body_size() {
        let data = b"hello";
        let result = Command::parse_protocol("put 1024 0 60 11", Some(data));
        assert!(matches!(result, Err(CommandError::BodySizeMismatch { .. })));
    }

    #[test]
    fn test_parse_put_command_no_body() {
        let result = Command::parse_protocol("put 1024 0 60 11", None);
        assert!(matches!(result, Err(CommandError::MissingBody)));
    }

    #[test]
    fn test_parse_simple_commands() {
        assert!(matches!(
            Command::parse_protocol("stats", None),
            Ok(Command::Stats)
        ));
        assert!(matches!(
            Command::parse_protocol("quit", None),
            Ok(Command::Quit)
        ));
        assert!(matches!(
            Command::parse_protocol("reserve", None),
            Ok(Command::Reserve)
        ));
        assert!(matches!(
            Command::parse_protocol("peek-ready", None),
            Ok(Command::PeekReady)
        ));
        assert!(matches!(
            Command::parse_protocol("peek-delayed", None),
            Ok(Command::PeekDelayed)
        ));
        assert!(matches!(
            Command::parse_protocol("peek-buried", None),
            Ok(Command::PeekBuried)
        ));
        assert!(matches!(
            Command::parse_protocol("list-tubes", None),
            Ok(Command::ListTubes)
        ));
        assert!(matches!(
            Command::parse_protocol("list-tube-used", None),
            Ok(Command::ListTubeUsed)
        ));
        assert!(matches!(
            Command::parse_protocol("list-tubes-watched", None),
            Ok(Command::ListTubesWatched)
        ));
    }

    #[test]
    fn test_parse_commands_with_single_arg() {
        let cmd = Command::parse_protocol("use default", None).unwrap();
        assert!(matches!(cmd, Command::Use { tube } if tube == "default"));

        let cmd = Command::parse_protocol("delete 123", None).unwrap();
        assert!(matches!(cmd, Command::Delete { id } if id == 123));

        let cmd = Command::parse_protocol("touch 456", None).unwrap();
        assert!(matches!(cmd, Command::Touch { id } if id == 456));

        let cmd = Command::parse_protocol("peek 789", None).unwrap();
        assert!(matches!(cmd, Command::Peek { id } if id == 789));

        let cmd = Command::parse_protocol("kick 10", None).unwrap();
        assert!(matches!(cmd, Command::Kick { bound } if bound == 10));

        let cmd = Command::parse_protocol("kick-job 999", None).unwrap();
        assert!(matches!(cmd, Command::KickJob { id } if id == 999));

        let cmd = Command::parse_protocol("stats-job 111", None).unwrap();
        assert!(matches!(cmd, Command::StatsJob { id } if id == 111));

        let cmd = Command::parse_protocol("watch mytube", None).unwrap();
        assert!(matches!(cmd, Command::Watch { tube } if tube == "mytube"));

        let cmd = Command::parse_protocol("ignore oldtube", None).unwrap();
        assert!(matches!(cmd, Command::Ignore { tube } if tube == "oldtube"));

        let cmd = Command::parse_protocol("stats-tube testtube", None).unwrap();
        assert!(matches!(cmd, Command::StatsTube { tube } if tube == "testtube"));

        let cmd = Command::parse_protocol("reserve-with-timeout 30", None).unwrap();
        assert!(matches!(cmd, Command::ReserveWithTimeout { timeout } if timeout == 30));

        let cmd = Command::parse_protocol("reserve-job 555", None).unwrap();
        assert!(matches!(cmd, Command::ReserveJob { id } if id == 555));
    }

    #[test]
    fn test_parse_commands_with_multiple_args() {
        let cmd = Command::parse_protocol("release 123 1024 30", None).unwrap();
        assert!(
            matches!(cmd, Command::Release { id, pri, delay } if id == 123 && pri == 1024 && delay == 30)
        );

        let cmd = Command::parse_protocol("bury 456 512", None).unwrap();
        assert!(matches!(cmd, Command::Bury { id, pri } if id == 456 && pri == 512));

        let cmd = Command::parse_protocol("pause-tube slowtube 60", None).unwrap();
        assert!(
            matches!(cmd, Command::PauseTube { tube, delay } if tube == "slowtube" && delay == 60)
        );
    }

    #[test]
    fn test_parse_invalid_commands() {
        assert!(matches!(
            Command::parse_protocol("", None),
            Err(CommandError::EmptyCommand)
        ));
        assert!(matches!(
            Command::parse_protocol("unknown-command", None),
            Err(CommandError::UnknownCommand(_))
        ));
        assert!(matches!(
            Command::parse_protocol("delete", None),
            Err(CommandError::ParseError(_))
        ));
        assert!(matches!(
            Command::parse_protocol("delete abc", None),
            Err(CommandError::ParseError(_))
        ));
        assert!(matches!(
            Command::parse_protocol("release 123", None),
            Err(CommandError::ParseError(_))
        ));
        assert!(matches!(
            Command::parse_protocol("release 123 abc 30", None),
            Err(CommandError::ParseError(_))
        ));
        assert!(matches!(
            Command::parse_protocol("put 1024 0 60", None),
            Err(CommandError::ParseError(_))
        ));
        assert!(matches!(
            Command::parse_protocol("put abc 0 60 5", None),
            Err(CommandError::ParseError(_))
        ));
        assert!(matches!(
            Command::parse_protocol("kick", None),
            Err(CommandError::ParseError(_))
        ));
        assert!(matches!(
            Command::parse_protocol("kick abc", None),
            Err(CommandError::ParseError(_))
        ));
        assert!(matches!(
            Command::parse_protocol("use", None),
            Err(CommandError::ParseError(_))
        ));
        assert!(matches!(
            Command::parse_protocol("watch", None),
            Err(CommandError::ParseError(_))
        ));
        assert!(matches!(
            Command::parse_protocol("ignore", None),
            Err(CommandError::ParseError(_))
        ));
    }

    #[test]
    fn test_parse_extra_arguments() {
        assert!(matches!(
            Command::parse_protocol("stats extra", None),
            Err(CommandError::ParseError(_))
        ));
        assert!(matches!(
            Command::parse_protocol("quit now", None),
            Err(CommandError::ParseError(_))
        ));
        assert!(matches!(
            Command::parse_protocol("delete 123 extra", None),
            Err(CommandError::ParseError(_))
        ));
    }

    #[test]
    fn test_case_insensitive_commands() {
        assert!(matches!(
            Command::parse_protocol("STATS", None),
            Ok(Command::Stats)
        ));
        assert!(matches!(
            Command::parse_protocol("Stats", None),
            Ok(Command::Stats)
        ));
        assert!(matches!(
            Command::parse_protocol("StAtS", None),
            Ok(Command::Stats)
        ));

        let cmd = Command::parse_protocol("USE default", None).unwrap();
        assert!(matches!(cmd, Command::Use { tube } if tube == "default"));
    }

    #[test]
    fn test_whitespace_handling() {
        assert!(matches!(
            Command::parse_protocol("  stats  ", None),
            Ok(Command::Stats)
        ));
        assert!(matches!(
            Command::parse_protocol("\tstats\t", None),
            Ok(Command::Stats)
        ));

        let cmd = Command::parse_protocol("  use   default  ", None).unwrap();
        assert!(matches!(cmd, Command::Use { tube } if tube == "default"));

        let cmd = Command::parse_protocol("delete\t123", None).unwrap();
        assert!(matches!(cmd, Command::Delete { id } if id == 123));
    }

    #[test]
    fn test_numeric_edge_cases() {
        // Test maximum values
        let cmd = Command::parse_protocol(&format!("delete {}", u64::MAX), None).unwrap();
        assert!(matches!(cmd, Command::Delete { id } if id == u64::MAX));

        let cmd = Command::parse_protocol(&format!("kick {}", u32::MAX), None).unwrap();
        assert!(matches!(cmd, Command::Kick { bound } if bound == u32::MAX));

        // Test zero values
        let cmd = Command::parse_protocol("delete 0", None).unwrap();
        assert!(matches!(cmd, Command::Delete { id } if id == 0));

        let cmd = Command::parse_protocol("kick 0", None).unwrap();
        assert!(matches!(cmd, Command::Kick { bound } if bound == 0));
    }

    #[test]
    fn test_tube_name_edge_cases() {
        // Test tube names with special characters (allowed in beanstalkd)
        let cmd = Command::parse_protocol("use tube-with-dashes", None).unwrap();
        assert!(matches!(cmd, Command::Use { tube } if tube == "tube-with-dashes"));

        let cmd = Command::parse_protocol("use tube_with_underscores", None).unwrap();
        assert!(matches!(cmd, Command::Use { tube } if tube == "tube_with_underscores"));

        let cmd = Command::parse_protocol("use tube123", None).unwrap();
        assert!(matches!(cmd, Command::Use { tube } if tube == "tube123"));
    }

    #[test]
    fn test_serde_serialization() {
        let commands = vec![
            Command::Use {
                tube: "default".to_string(),
            },
            Command::Delete { id: 123 },
            Command::Stats,
            Command::Reserve,
            Command::Release {
                id: 456,
                pri: 1024,
                delay: 30,
            },
        ];

        for cmd in commands {
            let json = serde_json::to_string(&cmd).unwrap();
            let deserialized: Command = serde_json::from_str(&json).unwrap();
            assert_eq!(cmd, deserialized);
        }
    }

    #[test]
    fn test_parse_release_command() {
        let cmd = Command::parse_protocol("release 123 1024 30", None).unwrap();

        if let Command::Release { id, pri, delay } = cmd {
            assert_eq!(id, 123);
            assert_eq!(pri, 1024);
            assert_eq!(delay, 30);
        } else {
            panic!("Expected Release command");
        }
    }

    #[test]
    fn test_parse_bury_command() {
        let cmd = Command::parse_protocol("bury 456 2048", None).unwrap();

        if let Command::Bury { id, pri } = cmd {
            assert_eq!(id, 456);
            assert_eq!(pri, 2048);
        } else {
            panic!("Expected Bury command");
        }
    }

    #[test]
    fn test_parse_pause_tube_command() {
        let cmd = Command::parse_protocol("pause-tube test-tube 60", None).unwrap();

        if let Command::PauseTube { tube, delay } = cmd {
            assert_eq!(tube, "test-tube");
            assert_eq!(delay, 60);
        } else {
            panic!("Expected PauseTube command");
        }
    }

    #[test]
    fn test_parse_no_args_commands() {
        let commands = vec![
            ("stats", Command::Stats),
            ("peek-ready", Command::PeekReady),
            ("peek-delayed", Command::PeekDelayed),
            ("peek-buried", Command::PeekBuried),
            ("list-tubes", Command::ListTubes),
            ("list-tube-used", Command::ListTubeUsed),
            ("list-tubes-watched", Command::ListTubesWatched),
            ("quit", Command::Quit),
        ];

        for (cmd_str, expected) in commands {
            let parsed = Command::parse_protocol(cmd_str, None).unwrap();
            assert_eq!(
                std::mem::discriminant(&parsed),
                std::mem::discriminant(&expected)
            );
        }
    }
}
