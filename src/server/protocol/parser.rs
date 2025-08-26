//! Protocol parser utilities for beanstalkd commands and responses.

use std::str::SplitWhitespace;
use thiserror::Error;

/// Parser-specific errors that can occur during argument parsing.
#[derive(Debug, Error, Clone, PartialEq)]
pub enum ParseError {
    #[error("Missing required argument")]
    MissingArgument,

    #[error("Invalid argument format: {0}")]
    InvalidFormat(String),

    #[error("Unexpected extra arguments")]
    ExtraArguments,

    #[error("Invalid number: {0}")]
    InvalidNumber(String),

    #[error("Argument out of range: {0}")]
    OutOfRange(String),
}

/// A helper for parsing command arguments with better error handling.
#[derive(Debug)]
pub struct ArgumentParser<'a> {
    parts: SplitWhitespace<'a>,
    consumed: usize,
}

impl<'a> ArgumentParser<'a> {
    /// Creates a new argument parser from a line of text.
    pub fn new(line: &'a str) -> Self {
        let mut parts = line.trim_end().split_whitespace();
        // Skip the command name
        parts.next();

        Self { parts, consumed: 0 }
    }

    /// Parses the next argument as the specified type.
    pub fn next<T>(&mut self) -> Result<T, ParseError>
    where
        T: std::str::FromStr,
        T::Err: std::fmt::Display,
    {
        let arg = self.parts.next().ok_or(ParseError::MissingArgument)?;
        self.consumed += 1;
        arg.parse()
            .map_err(|e| ParseError::InvalidFormat(format!("{}: {}", arg, e)))
    }

    /// Parses the next argument as a string.
    pub fn next_string(&mut self) -> Result<String, ParseError> {
        let arg = self.parts.next().ok_or(ParseError::MissingArgument)?;
        self.consumed += 1;
        Ok(arg.to_string())
    }

    /// Ensures no more arguments remain.
    pub fn finish(mut self) -> Result<(), ParseError> {
        if self.parts.next().is_some() {
            Err(ParseError::ExtraArguments)
        } else {
            Ok(())
        }
    }

    /// Parses exactly N arguments of the same type.
    pub fn next_n<T, const N: usize>(&mut self) -> Result<[T; N], ParseError>
    where
        T: std::str::FromStr + Default + Copy,
        T::Err: std::fmt::Display,
    {
        let mut result = [T::default(); N];
        for item in result.iter_mut() {
            *item = self.next()?;
        }
        Ok(result)
    }

    /// Parses a tuple of different types.
    pub fn next_tuple<T1, T2>(&mut self) -> Result<(T1, T2), ParseError>
    where
        T1: std::str::FromStr,
        T1::Err: std::fmt::Display,
        T2: std::str::FromStr,
        T2::Err: std::fmt::Display,
    {
        Ok((self.next()?, self.next()?))
    }

    /// Parses a tuple of three different types.
    pub fn next_tuple3<T1, T2, T3>(&mut self) -> Result<(T1, T2, T3), ParseError>
    where
        T1: std::str::FromStr,
        T1::Err: std::fmt::Display,
        T2: std::str::FromStr,
        T2::Err: std::fmt::Display,
        T3: std::str::FromStr,
        T3::Err: std::fmt::Display,
    {
        Ok((self.next()?, self.next()?, self.next()?))
    }

    /// Parses a tuple of four different types.
    pub fn next_tuple4<T1, T2, T3, T4>(&mut self) -> Result<(T1, T2, T3, T4), ParseError>
    where
        T1: std::str::FromStr,
        T1::Err: std::fmt::Display,
        T2: std::str::FromStr,
        T2::Err: std::fmt::Display,
        T3: std::str::FromStr,
        T3::Err: std::fmt::Display,
        T4: std::str::FromStr,
        T4::Err: std::fmt::Display,
    {
        Ok((self.next()?, self.next()?, self.next()?, self.next()?))
    }

    /// Returns the number of arguments consumed so far.
    pub fn consumed_count(&self) -> usize {
        self.consumed
    }

    /// Helper function for parsing commands/responses with no arguments.
    pub fn parse_no_args<T, E>(line: &str, value: T) -> Result<T, E>
    where
        E: From<ParseError>,
    {
        ArgumentParser::new(line).finish()?;
        Ok(value)
    }

    /// Helper function for parsing commands/responses with a single u64 argument.
    pub fn parse_single_u64<T, E>(line: &str, f: impl FnOnce(u64) -> T) -> Result<T, E>
    where
        E: From<ParseError>,
    {
        let mut parser = ArgumentParser::new(line);
        let id: u64 = parser.next()?;
        parser.finish()?;
        Ok(f(id))
    }

    /// Helper function for parsing commands/responses with a single u32 argument.
    pub fn parse_single_u32<T, E>(line: &str, f: impl FnOnce(u32) -> T) -> Result<T, E>
    where
        E: From<ParseError>,
    {
        let mut parser = ArgumentParser::new(line);
        let value: u32 = parser.next()?;
        parser.finish()?;
        Ok(f(value))
    }

    /// Helper function for parsing commands/responses with a single string argument.
    pub fn parse_single_string<T, E>(line: &str, f: impl FnOnce(String) -> T) -> Result<T, E>
    where
        E: From<ParseError>,
    {
        let mut parser = ArgumentParser::new(line);
        let value: String = parser.next_string()?;
        parser.finish()?;
        Ok(f(value))
    }

    /// Helper function for parsing commands/responses with two arguments.
    pub fn parse_two_args<T1, T2, R, E>(line: &str, f: impl FnOnce(T1, T2) -> R) -> Result<R, E>
    where
        T1: std::str::FromStr,
        T2: std::str::FromStr,
        T1::Err: std::fmt::Display,
        T2::Err: std::fmt::Display,
        E: From<ParseError>,
    {
        let mut parser = ArgumentParser::new(line);
        let (arg1, arg2): (T1, T2) = parser.next_tuple()?;
        parser.finish()?;
        Ok(f(arg1, arg2))
    }

    /// Helper function for parsing commands/responses with three arguments.
    pub fn parse_three_args<T1, T2, T3, R, E>(
        line: &str,
        f: impl FnOnce(T1, T2, T3) -> R,
    ) -> Result<R, E>
    where
        T1: std::str::FromStr,
        T2: std::str::FromStr,
        T3: std::str::FromStr,
        T1::Err: std::fmt::Display,
        T2::Err: std::fmt::Display,
        T3::Err: std::fmt::Display,
        E: From<ParseError>,
    {
        let mut parser = ArgumentParser::new(line);
        let (arg1, arg2, arg3): (T1, T2, T3) = parser.next_tuple3()?;
        parser.finish()?;
        Ok(f(arg1, arg2, arg3))
    }

    /// Helper function for parsing commands/responses with four arguments.
    pub fn parse_four_args<T1, T2, T3, T4, R, E>(
        line: &str,
        f: impl FnOnce(T1, T2, T3, T4) -> R,
    ) -> Result<R, E>
    where
        T1: std::str::FromStr,
        T2: std::str::FromStr,
        T3: std::str::FromStr,
        T4: std::str::FromStr,
        T1::Err: std::fmt::Display,
        T2::Err: std::fmt::Display,
        T3::Err: std::fmt::Display,
        T4::Err: std::fmt::Display,
        E: From<ParseError>,
    {
        let mut parser = ArgumentParser::new(line);
        let (arg1, arg2, arg3, arg4): (T1, T2, T3, T4) = parser.next_tuple4()?;
        parser.finish()?;
        Ok(f(arg1, arg2, arg3, arg4))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_argument_parser() {
        let mut parser = ArgumentParser::new("put 1024 0 60 11");

        let pri: u32 = parser.next().unwrap();
        let delay: u32 = parser.next().unwrap();
        let ttr: u32 = parser.next().unwrap();
        let bytes: usize = parser.next().unwrap();

        assert_eq!(pri, 1024);
        assert_eq!(delay, 0);
        assert_eq!(ttr, 60);
        assert_eq!(bytes, 11);

        parser.finish().unwrap();
    }

    #[test]
    fn test_tuple_parsing() {
        let mut parser = ArgumentParser::new("release 123 1024 30");

        let id: u64 = parser.next().unwrap();
        let (pri, delay): (u32, u32) = parser.next_tuple().unwrap();

        assert_eq!(id, 123);
        assert_eq!(pri, 1024);
        assert_eq!(delay, 30);

        parser.finish().unwrap();
    }

    #[test]
    fn test_extra_arguments_error() {
        let parser = ArgumentParser::new("stats extra");
        assert!(parser.finish().is_err());
    }

    #[test]
    fn test_string_parsing() {
        let mut parser = ArgumentParser::new("use default-tube");
        let tube: String = parser.next_string().unwrap();
        assert_eq!(tube, "default-tube");
        parser.finish().unwrap();
    }

    #[test]
    fn test_array_parsing() {
        let mut parser = ArgumentParser::new("test 1 2 3");
        let values: [u32; 3] = parser.next_n().unwrap();
        assert_eq!(values, [1, 2, 3]);
        parser.finish().unwrap();
    }
}
