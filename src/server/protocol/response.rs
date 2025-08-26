//! Response parsing and serialization for beanstalkd protocol.

use super::parser::{ArgumentParser, ParseError};
use serde::{Deserialize, Serialize};
use std::fmt;
use thiserror::Error;

/// Response-specific errors that can occur during response parsing.
#[derive(Debug, Error, Clone, PartialEq)]
pub enum ResponseError {
    #[error("Unknown response: {0}")]
    UnknownResponse(String),

    #[error("Invalid response format")]
    BadFormat,

    #[error("Missing response body")]
    MissingBody,

    #[error("Body size mismatch: expected {expected}, got {actual}")]
    BodySizeMismatch { expected: usize, actual: usize },

    #[error("Parse error: {0}")]
    ParseError(#[from] ParseError),

    #[error("Empty response line")]
    EmptyResponse,

    #[error("Invalid YAML data: {0}")]
    InvalidYaml(String),
}

/// Represents a response from the beanstalkd server.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", content = "data")]
pub enum Response {
    // Success responses
    #[serde(rename = "INSERTED")]
    Inserted(u64),

    #[serde(rename = "BURIED")]
    Buried(u64),

    #[serde(rename = "USING")]
    Using(String),

    #[serde(rename = "WATCHING")]
    Watching(u32),

    #[serde(rename = "DELETED")]
    Deleted,

    #[serde(rename = "RELEASED")]
    Released,

    #[serde(rename = "TOUCHED")]
    Touched,

    #[serde(rename = "KICKED")]
    Kicked(u32),

    #[serde(rename = "PAUSED")]
    Paused,

    // Job responses with data
    #[serde(rename = "RESERVED")]
    Reserved {
        id: u64,
        bytes: usize,
        #[serde(with = "serde_bytes")]
        data: Vec<u8>,
    },

    #[serde(rename = "FOUND")]
    Found {
        id: u64,
        bytes: usize,
        #[serde(with = "serde_bytes")]
        data: Vec<u8>,
    },

    // Stats and list responses with YAML data
    #[serde(rename = "OK")]
    Ok {
        bytes: usize,
        #[serde(with = "serde_bytes")]
        data: Vec<u8>,
    },

    /// Client has requested to close the connection
    #[serde(rename = "QUIT")]
    Quit,

    // Error responses
    #[serde(rename = "OUT_OF_MEMORY")]
    OutOfMemory,

    #[serde(rename = "INTERNAL_ERROR")]
    InternalError,

    #[serde(rename = "DRAINING")]
    Draining,

    #[serde(rename = "BAD_FORMAT")]
    BadFormat,

    #[serde(rename = "UNKNOWN_COMMAND")]
    UnknownCommand,

    #[serde(rename = "EXPECTED_CRLF")]
    ExpectedCRLF,

    #[serde(rename = "JOB_TOO_BIG")]
    JobTooBig,

    #[serde(rename = "DEADLINE_SOON")]
    DeadlineSoon,

    #[serde(rename = "TIMED_OUT")]
    TimedOut,

    #[serde(rename = "NOT_FOUND")]
    NotFound,

    #[serde(rename = "NOT_IGNORED")]
    NotIgnored,

    // Custom error with message
    #[serde(rename = "ERROR")]
    Error {
        bytes: usize,
        #[serde(with = "serde_bytes")]
        data: Vec<u8>,
    },
}

impl Response {
    /// Parses a single ASCII protocol line (and optional body) into a Response.
    pub fn parse_protocol(line: &str, body: Option<&[u8]>) -> Result<Response, ResponseError> {
        let mut parts = line.trim_end().split_whitespace();
        let resp = match parts.next() {
            Some(s) => s.to_ascii_uppercase(),
            None => return Err(ResponseError::EmptyResponse),
        };

        match resp.as_str() {
            "BAD_FORMAT" => ArgumentParser::parse_no_args(line, Response::BadFormat),
            "BURIED" => ArgumentParser::parse_single_u64(line, Response::Buried),
            "DEADLINE_SOON" => ArgumentParser::parse_no_args(line, Response::DeadlineSoon),
            "DELETED" => ArgumentParser::parse_no_args(line, Response::Deleted),
            "DRAINING" => ArgumentParser::parse_no_args(line, Response::Draining),
            "ERROR" => Self::parse_error(line, body),
            "EXPECTED_CRLF" => ArgumentParser::parse_no_args(line, Response::ExpectedCRLF),
            "FOUND" => Self::parse_found(line, body),
            "INSERTED" => ArgumentParser::parse_single_u64(line, Response::Inserted),
            "INTERNAL_ERROR" => ArgumentParser::parse_no_args(line, Response::InternalError),
            "JOB_TOO_BIG" => ArgumentParser::parse_no_args(line, Response::JobTooBig),
            "KICKED" => ArgumentParser::parse_single_u32(line, Response::Kicked),
            "NOT_FOUND" => ArgumentParser::parse_no_args(line, Response::NotFound),
            "NOT_IGNORED" => ArgumentParser::parse_no_args(line, Response::NotIgnored),
            "OK" => Self::parse_ok(line, body),
            "OUT_OF_MEMORY" => ArgumentParser::parse_no_args(line, Response::OutOfMemory),
            "PAUSED" => ArgumentParser::parse_no_args(line, Response::Paused),
            "QUIT" => ArgumentParser::parse_no_args(line, Response::Quit),
            "RELEASED" => ArgumentParser::parse_no_args(line, Response::Released),
            "RESERVED" => Self::parse_reserved(line, body),
            "TIMED_OUT" => ArgumentParser::parse_no_args(line, Response::TimedOut),
            "TOUCHED" => ArgumentParser::parse_no_args(line, Response::Touched),
            "UNKNOWN_COMMAND" => ArgumentParser::parse_no_args(line, Response::UnknownCommand),
            "USING" => ArgumentParser::parse_single_string(line, Response::Using),
            "WATCHING" => ArgumentParser::parse_single_u32(line, Response::Watching),
            _ => Err(ResponseError::UnknownResponse(resp)),
        }
    }

    fn parse_reserved(line: &str, body: Option<&[u8]>) -> Result<Response, ResponseError> {
        let mut parser = ArgumentParser::new(line);
        let (id, bytes): (u64, usize) = parser.next_tuple()?;
        parser.finish()?;

        let data = match body {
            Some(b) if b.len() == bytes => b.to_vec(),
            Some(b) => {
                return Err(ResponseError::BodySizeMismatch {
                    expected: bytes,
                    actual: b.len(),
                });
            }
            None => return Err(ResponseError::MissingBody),
        };

        Ok(Response::Reserved { id, bytes, data })
    }

    fn parse_found(line: &str, body: Option<&[u8]>) -> Result<Response, ResponseError> {
        let mut parser = ArgumentParser::new(line);
        let (id, bytes): (u64, usize) = parser.next_tuple()?;
        parser.finish()?;

        let data = match body {
            Some(b) if b.len() == bytes => b.to_vec(),
            Some(b) => {
                return Err(ResponseError::BodySizeMismatch {
                    expected: bytes,
                    actual: b.len(),
                });
            }
            None => return Err(ResponseError::MissingBody),
        };

        Ok(Response::Found { id, bytes, data })
    }

    fn parse_ok(line: &str, body: Option<&[u8]>) -> Result<Response, ResponseError> {
        let mut parser = ArgumentParser::new(line);
        let bytes: usize = parser.next()?;
        parser.finish()?;

        let data = match body {
            Some(b) if b.len() == bytes => b.to_vec(),
            Some(b) => {
                return Err(ResponseError::BodySizeMismatch {
                    expected: bytes,
                    actual: b.len(),
                });
            }
            None => return Err(ResponseError::MissingBody),
        };

        Ok(Response::Ok { bytes, data })
    }

    fn parse_error(line: &str, body: Option<&[u8]>) -> Result<Response, ResponseError> {
        let mut parser = ArgumentParser::new(line);
        let bytes: usize = parser.next()?;
        parser.finish()?;

        let data = match body {
            Some(b) if b.len() == bytes => b.to_vec(),
            Some(b) => {
                return Err(ResponseError::BodySizeMismatch {
                    expected: bytes,
                    actual: b.len(),
                });
            }
            None => return Err(ResponseError::MissingBody),
        };

        Ok(Response::Error { bytes, data })
    }

    /// Returns the data payload if this response contains data.
    pub fn data(&self) -> Option<&[u8]> {
        match self {
            Response::Reserved { data, .. } => Some(data),
            Response::Found { data, .. } => Some(data),
            Response::Ok { data, .. } => Some(data),
            Response::Error { data, .. } => Some(data),
            _ => None,
        }
    }

    /// Returns true if this response contains data.
    pub fn has_data(&self) -> bool {
        self.data().is_some()
    }

    /// Returns the expected body size for responses that contain data.
    pub fn expected_body_size(&self) -> Option<usize> {
        match self {
            Response::Reserved { bytes, .. } => Some(*bytes),
            Response::Found { bytes, .. } => Some(*bytes),
            Response::Ok { bytes, .. } => Some(*bytes),
            _ => None,
        }
    }

    /// Serialize to JSON for debugging/logging
    pub fn to_json(&self) -> Result<String, serde_json::Error> {
        serde_json::to_string(self)
    }

    /// Deserialize from JSON
    pub fn from_json(json: &str) -> Result<Self, serde_json::Error> {
        serde_json::from_str(json)
    }

    /// Serialize to YAML
    pub fn to_yaml(&self) -> Result<String, serde_yaml::Error> {
        serde_yaml::to_string(self)
    }

    /// Deserialize from YAML
    pub fn from_yaml(yaml: &str) -> Result<Self, serde_yaml::Error> {
        serde_yaml::from_str(yaml)
    }

    /// Creates an Error response from a string message.
    pub fn error_from_string(message: &str) -> Self {
        let data = message.as_bytes().to_vec();
        let bytes = data.len();
        Response::Error { bytes, data }
    }

    /// Gets the error message as a string if this is an Error response.
    pub fn error_message(&self) -> Option<String> {
        match self {
            Response::Error { data, .. } => String::from_utf8(data.clone()).ok(),
            _ => None,
        }
    }
    /// Convert response to bytes for sending over the wire
    pub fn to_bytes(&self) -> Vec<u8> {
        match self {
            Response::Inserted(id) => format!("INSERTED {}\r\n", id).into_bytes(),
            Response::Buried(id) => format!("BURIED {}\r\n", id).into_bytes(),
            Response::Using(tube) => format!("USING {}\r\n", tube).into_bytes(),
            Response::Reserved { id, bytes, data } => {
                let mut result = format!("RESERVED {} {}\r\n", id, bytes).into_bytes();
                result.extend_from_slice(data);
                result.extend_from_slice(b"\r\n");
                result
            }
            Response::Deleted => b"DELETED\r\n".to_vec(),
            Response::Released => b"RELEASED\r\n".to_vec(),
            Response::Touched => b"TOUCHED\r\n".to_vec(),
            Response::Watching(count) => format!("WATCHING {}\r\n", count).into_bytes(),
            Response::NotIgnored => b"NOT_IGNORED\r\n".to_vec(),
            Response::Found { id, bytes, data } => {
                let mut result = format!("FOUND {} {}\r\n", id, bytes).into_bytes();
                result.extend_from_slice(data);
                result.extend_from_slice(b"\r\n");
                result
            }
            Response::NotFound => b"NOT_FOUND\r\n".to_vec(),
            Response::Ok { bytes, data } => {
                let mut result = format!("OK {}\r\n", bytes).into_bytes();
                result.extend_from_slice(data);
                result.extend_from_slice(b"\r\n");
                result
            }
            Response::OutOfMemory => b"OUT_OF_MEMORY\r\n".to_vec(),
            Response::InternalError => b"INTERNAL_ERROR\r\n".to_vec(),
            Response::Draining => b"DRAINING\r\n".to_vec(),
            Response::BadFormat => b"BAD_FORMAT\r\n".to_vec(),
            Response::UnknownCommand => b"UNKNOWN_COMMAND\r\n".to_vec(),
            Response::ExpectedCRLF => b"EXPECTED_CRLF\r\n".to_vec(),
            Response::JobTooBig => b"JOB_TOO_BIG\r\n".to_vec(),
            Response::TimedOut => b"TIMED_OUT\r\n".to_vec(),
            Response::DeadlineSoon => b"DEADLINE_SOON\r\n".to_vec(),
            Response::Error { bytes, data } => {
                let mut result = format!("ERROR {}\r\n", bytes).into_bytes();
                result.extend_from_slice(data);
                result.extend_from_slice(b"\r\n");
                result
            }
            Response::Kicked(count) => format!("KICKED {}\r\n", count).into_bytes(),
            Response::Paused => b"PAUSED\r\n".to_vec(),
            Response::Quit => b"QUIT\r\n".to_vec(),
        }
    }
}

impl fmt::Display for Response {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        use Response::*;
        match self {
            Inserted(id) => write!(f, "INSERTED {}\r\n", id),
            Buried(id) => write!(f, "BURIED {}\r\n", id),
            Using(tube) => write!(f, "USING {}\r\n", tube),
            Watching(count) => write!(f, "WATCHING {}\r\n", count),
            Deleted => write!(f, "DELETED\r\n"),
            Released => write!(f, "RELEASED\r\n"),
            Touched => write!(f, "TOUCHED\r\n"),
            Kicked(count) => write!(f, "KICKED {}\r\n", count),
            Paused => write!(f, "PAUSED\r\n"),
            Reserved { id, bytes, .. } => write!(f, "RESERVED {} {}\r\n", id, bytes),
            Found { id, bytes, .. } => write!(f, "FOUND {} {}\r\n", id, bytes),
            Ok { bytes, .. } => write!(f, "OK {}\r\n", bytes),
            OutOfMemory => write!(f, "OUT_OF_MEMORY\r\n"),
            InternalError => write!(f, "INTERNAL_ERROR\r\n"),
            Draining => write!(f, "DRAINING\r\n"),
            BadFormat => write!(f, "BAD_FORMAT\r\n"),
            UnknownCommand => write!(f, "UNKNOWN_COMMAND\r\n"),
            ExpectedCRLF => write!(f, "EXPECTED_CRLF\r\n"),
            JobTooBig => write!(f, "JOB_TOO_BIG\r\n"),
            DeadlineSoon => write!(f, "DEADLINE_SOON\r\n"),
            TimedOut => write!(f, "TIMED_OUT\r\n"),
            NotFound => write!(f, "NOT_FOUND\r\n"),
            NotIgnored => write!(f, "NOT_IGNORED\r\n"),
            Error { bytes, .. } => write!(f, "ERROR {}\r\n", bytes),
            Quit => write!(f, "QUIT\r\n"),
        }
    }
}

/// Parses a response line (and optional body) into a Response.
///
/// For responses with data (like RESERVED, FOUND, OK), pass the body as `Some(&[u8])`.
/// Returns a Response on success, or an error Response on failure.
///
/// # Examples
///
/// ```rust
/// use rust_beanstalkd::protocol::{parse_response, Response};
///
/// // Simple response
/// let resp = parse_response("DELETED", None).unwrap();
/// assert!(matches!(resp, Response::Deleted));
///
/// // Response with arguments
/// let resp = parse_response("INSERTED 123", None).unwrap();
/// assert!(matches!(resp, Response::Inserted(123)));
///
/// // Response with body
/// let data = b"hello world";
/// let resp = parse_response("RESERVED 123 11", Some(data)).unwrap();
/// assert!(matches!(resp, Response::Reserved { id: 123, bytes: 11, .. }));
/// ```
pub fn parse_response(line: &str, body: Option<&[u8]>) -> Result<Response, ResponseError> {
    Response::parse_protocol(line, body)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_simple_responses() {
        assert!(matches!(
            parse_response("DELETED", None),
            Ok(Response::Deleted)
        ));
        assert!(matches!(
            parse_response("RELEASED", None),
            Ok(Response::Released)
        ));
        assert!(matches!(
            parse_response("TOUCHED", None),
            Ok(Response::Touched)
        ));
        assert!(matches!(
            parse_response("PAUSED", None),
            Ok(Response::Paused)
        ));
        assert!(matches!(
            parse_response("DEADLINE_SOON", None),
            Ok(Response::DeadlineSoon)
        ));
        assert!(matches!(
            parse_response("TIMED_OUT", None),
            Ok(Response::TimedOut)
        ));
        assert!(matches!(
            parse_response("EXPECTED_CRLF", None),
            Ok(Response::ExpectedCRLF)
        ));
        assert!(matches!(
            parse_response("JOB_TOO_BIG", None),
            Ok(Response::JobTooBig)
        ));
        assert!(matches!(
            parse_response("DRAINING", None),
            Ok(Response::Draining)
        ));
        assert!(matches!(
            parse_response("NOT_FOUND", None),
            Ok(Response::NotFound)
        ));
        assert!(matches!(
            parse_response("NOT_IGNORED", None),
            Ok(Response::NotIgnored)
        ));
        assert!(matches!(
            parse_response("OUT_OF_MEMORY", None),
            Ok(Response::OutOfMemory)
        ));
        assert!(matches!(
            parse_response("INTERNAL_ERROR", None),
            Ok(Response::InternalError)
        ));
        assert!(matches!(
            parse_response("BAD_FORMAT", None),
            Ok(Response::BadFormat)
        ));
        assert!(matches!(
            parse_response("UNKNOWN_COMMAND", None),
            Ok(Response::UnknownCommand)
        ));
        assert!(matches!(parse_response("QUIT", None), Ok(Response::Quit)));
    }

    #[test]
    fn test_parse_responses_with_single_arg() {
        let resp = parse_response("INSERTED 123", None).unwrap();
        assert!(matches!(resp, Response::Inserted(123)));

        let resp = parse_response("BURIED 456", None).unwrap();
        assert!(matches!(resp, Response::Buried(456)));

        let resp = parse_response("USING default", None).unwrap();
        assert!(matches!(resp, Response::Using(tube) if tube == "default"));

        let resp = parse_response("WATCHING 3", None).unwrap();
        assert!(matches!(resp, Response::Watching(3)));

        let resp = parse_response("KICKED 5", None).unwrap();
        assert!(matches!(resp, Response::Kicked(5)));
    }

    #[test]
    fn test_parse_responses_with_data() {
        let data = b"hello world";

        let resp = parse_response("RESERVED 123 11", Some(data)).unwrap();
        assert!(matches!(
            resp,
            Response::Reserved {
                id: 123,
                bytes: 11,
                ..
            }
        ));
        assert_eq!(resp.data().unwrap(), data);

        let resp = parse_response("FOUND 456 11", Some(data)).unwrap();
        assert!(matches!(
            resp,
            Response::Found {
                id: 456,
                bytes: 11,
                ..
            }
        ));
        assert_eq!(resp.data().unwrap(), data);

        let resp = parse_response("OK 11", Some(data)).unwrap();
        assert!(matches!(resp, Response::Ok { bytes: 11, .. }));
        assert_eq!(resp.data().unwrap(), data);
    }

    #[test]
    fn test_parse_responses_with_wrong_body_size() {
        let data = b"hello";

        let result = parse_response("RESERVED 123 11", Some(data));
        assert!(matches!(
            result,
            Err(ResponseError::BodySizeMismatch { .. })
        ));

        let result = parse_response("FOUND 456 11", Some(data));
        assert!(matches!(
            result,
            Err(ResponseError::BodySizeMismatch { .. })
        ));

        let result = parse_response("OK 11", Some(data));
        assert!(matches!(
            result,
            Err(ResponseError::BodySizeMismatch { .. })
        ));
    }

    #[test]
    fn test_parse_responses_missing_body() {
        let result = parse_response("RESERVED 123 11", None);
        assert!(matches!(result, Err(ResponseError::MissingBody)));

        let result = parse_response("FOUND 456 11", None);
        assert!(matches!(result, Err(ResponseError::MissingBody)));

        let result = parse_response("OK 11", None);
        assert!(matches!(result, Err(ResponseError::MissingBody)));
    }

    #[test]
    fn test_parse_invalid_responses() {
        assert!(matches!(
            parse_response("", None),
            Err(ResponseError::EmptyResponse)
        ));
        assert!(matches!(
            parse_response("INVALID", None),
            Err(ResponseError::UnknownResponse(_))
        ));
        assert!(matches!(
            parse_response("INSERTED", None),
            Err(ResponseError::ParseError(_))
        ));
        assert!(matches!(
            parse_response("INSERTED abc", None),
            Err(ResponseError::ParseError(_))
        ));
        assert!(matches!(
            parse_response("WATCHING", None),
            Err(ResponseError::ParseError(_))
        ));
        assert!(matches!(
            parse_response("WATCHING abc", None),
            Err(ResponseError::ParseError(_))
        ));
    }

    #[test]
    fn test_parse_extra_arguments() {
        assert!(matches!(
            parse_response("DELETED extra", None),
            Err(ResponseError::ParseError(_))
        ));
        assert!(matches!(
            parse_response("INSERTED 123 extra", None),
            Err(ResponseError::ParseError(_))
        ));
        assert!(matches!(
            parse_response("USING default extra", None),
            Err(ResponseError::ParseError(_))
        ));
    }

    #[test]
    fn test_case_sensitivity() {
        // Response parsing should be case-insensitive for the response type
        assert!(matches!(
            parse_response("deleted", None),
            Ok(Response::Deleted)
        ));
        assert!(matches!(
            parse_response("Deleted", None),
            Ok(Response::Deleted)
        ));
        assert!(matches!(
            parse_response("DELETED", None),
            Ok(Response::Deleted)
        ));

        let resp = parse_response("inserted 123", None).unwrap();
        assert!(matches!(resp, Response::Inserted(123)));
    }

    #[test]
    fn test_whitespace_handling() {
        assert!(matches!(
            parse_response("  DELETED  ", None),
            Ok(Response::Deleted)
        ));
        assert!(matches!(
            parse_response("\tDELETED\t", None),
            Ok(Response::Deleted)
        ));

        let resp = parse_response("  INSERTED   123  ", None).unwrap();
        assert!(matches!(resp, Response::Inserted(123)));

        let resp = parse_response("USING\tdefault", None).unwrap();
        assert!(matches!(resp, Response::Using(tube) if tube == "default"));
    }

    #[test]
    fn test_numeric_edge_cases() {
        // Test maximum values
        let resp = parse_response(&format!("INSERTED {}", u64::MAX), None).unwrap();
        assert!(matches!(resp, Response::Inserted(id) if id == u64::MAX));

        let resp = parse_response(&format!("WATCHING {}", u32::MAX), None).unwrap();
        assert!(matches!(resp, Response::Watching(count) if count == u32::MAX));

        // Test zero values
        let resp = parse_response("INSERTED 0", None).unwrap();
        assert!(matches!(resp, Response::Inserted(0)));

        let resp = parse_response("WATCHING 0", None).unwrap();
        assert!(matches!(resp, Response::Watching(0)));
    }

    #[test]
    fn test_tube_name_edge_cases() {
        // Test tube names with special characters
        let resp = parse_response("USING tube-with-dashes", None).unwrap();
        assert!(matches!(resp, Response::Using(tube) if tube == "tube-with-dashes"));

        let resp = parse_response("USING tube_with_underscores", None).unwrap();
        assert!(matches!(resp, Response::Using(tube) if tube == "tube_with_underscores"));

        let resp = parse_response("USING tube123", None).unwrap();
        assert!(matches!(resp, Response::Using(tube) if tube == "tube123"));
    }

    #[test]
    fn test_response_data_methods() {
        let data = b"test data";

        let resp = Response::Reserved {
            id: 123,
            bytes: data.len(),
            data: data.to_vec(),
        };
        assert!(resp.has_data());
        assert_eq!(resp.data().unwrap(), data);
        assert_eq!(resp.expected_body_size().unwrap(), data.len());

        let resp = Response::Deleted;
        assert!(!resp.has_data());
        assert!(resp.data().is_none());
        assert!(resp.expected_body_size().is_none());
    }

    #[test]
    fn test_serde_serialization() {
        let responses = vec![
            Response::Deleted,
            Response::Inserted(123),
            Response::Using("default".to_string()),
            Response::Reserved {
                id: 456,
                bytes: 11,
                data: b"hello world".to_vec(),
            },
            Response::error_from_string("timeout"),
        ];

        for resp in responses {
            let json = serde_json::to_string(&resp).unwrap();
            let deserialized: Response = serde_json::from_str(&json).unwrap();
            assert_eq!(resp, deserialized);
        }
    }

    #[test]
    fn test_display_formatting() {
        assert_eq!(format!("{}", Response::Deleted), "DELETED\r\n");
        assert_eq!(format!("{}", Response::Inserted(123)), "INSERTED 123\r\n");
        assert_eq!(
            format!("{}", Response::Using("default".to_string())),
            "USING default\r\n"
        );
        assert_eq!(format!("{}", Response::Watching(3)), "WATCHING 3\r\n");
        assert_eq!(
            format!("{}", Response::error_from_string("timeout")),
            "ERROR 7\r\n"
        );

        let resp = Response::Reserved {
            id: 123,
            bytes: 11,
            data: b"hello world".to_vec(),
        };
        assert_eq!(format!("{}", resp), "RESERVED 123 11\r\n");
    }

    #[test]
    fn test_error_message_parsing() {
        let data = b"connection timeout";
        let resp = parse_response("ERROR 18", Some(data)).unwrap();
        assert!(matches!(resp, Response::Error { bytes, .. } if bytes == 18));

        let data = b"multiple word error message";
        let resp = parse_response("ERROR 27", Some(data)).unwrap();
        assert!(matches!(resp, Response::Error { bytes,  .. } if bytes == 27));
    }

    #[test]
    fn test_roundtrip_parsing() {
        let responses = vec![
            Response::Deleted,
            Response::Released,
            Response::Touched,
            Response::Inserted(123),
            Response::Buried(456),
            Response::Using("test-tube".to_string()),
            Response::Watching(5),
            Response::Kicked(10),
        ];

        for original in responses {
            let formatted = format!("{}", original);
            let line = formatted.trim_end_matches("\r\n");
            let parsed = parse_response(line, None).unwrap();
            assert_eq!(original, parsed);
        }
    }

    #[test]
    fn test_roundtrip_parsing_with_data() {
        let data = b"test job data";
        let responses = vec![
            Response::Reserved {
                id: 123,
                bytes: data.len(),
                data: data.to_vec(),
            },
            Response::Found {
                id: 456,
                bytes: data.len(),
                data: data.to_vec(),
            },
            Response::Ok {
                bytes: data.len(),
                data: data.to_vec(),
            },
        ];

        for original in responses {
            let formatted = format!("{}", original);
            let line = formatted.trim_end_matches("\r\n");
            let parsed = parse_response(line, Some(data)).unwrap();
            assert_eq!(original, parsed);
        }
    }

    #[test]
    fn test_json_yaml_serialization() {
        let resp = Response::Reserved {
            id: 123,
            bytes: 11,
            data: b"hello world".to_vec(),
        };

        // Test JSON
        let json = resp.to_json().unwrap();
        let from_json = Response::from_json(&json).unwrap();
        assert_eq!(resp, from_json);

        // Test YAML
        let yaml = resp.to_yaml().unwrap();
        let from_yaml = Response::from_yaml(&yaml).unwrap();
        assert_eq!(resp, from_yaml);
    }

    #[test]
    fn test_error_from_string() {
        let resp = Response::error_from_string("connection timeout");
        assert!(matches!(resp, Response::Error { bytes, .. } if bytes == 18));
        assert_eq!(resp.error_message().unwrap(), "connection timeout");
    }

    #[test]
    fn test_error_message_method() {
        let resp = Response::Error {
            bytes: 16,
            data: b"connection timeout".to_vec(),
        };
        assert_eq!(resp.error_message().unwrap(), "connection timeout");

        let resp = Response::Deleted;
        assert!(resp.error_message().is_none());
    }
}
