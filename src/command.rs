//! Turns a frame from the client into a `Command` we understand.
//!
//! Clients send every command as an array of bulk strings,
//! e.g. `PING hello` arrives as `*2\r\n$4\r\nPING\r\n$5\r\nhello\r\n`.
//! This file only checks the shape of the command. Running it is elsewhere.

use crate::frame::Frame;
use std::fmt;
use crate::db::Side;
use std::time::Duration;

/// Our spec lets BLPOP / BRPOP wait on at most this many keys.
pub const MAX_BLOCKING_KEYS: usize = 5;

#[derive(Debug, PartialEq)]
pub enum Command {
     /// `PING` or `PING message`
     Ping(Option<Vec<u8>>),
     /// `GET key`
     Get { key: Vec<u8> },
     /// `SET key value` (no options like EX or NX)
     Set { key: Vec<u8>, value: Vec<u8> },
     /// `EXISTS key [key ...]`
     Exists { keys: Vec<Vec<u8>> },
     /// `SELECT index` (the range 0..=15 is checked when it runs)
     Select { index: i64 },
     /// `LPUSH key value [value ...]` (side = Left) or `RPUSH ...` (side = Right)
     Push {
          side: Side,
          key: Vec<u8>,
          values: Vec<Vec<u8>>,
     },
     /// `BLPOP key [key ...] timeout` (side = Left) or `BRPOP ...` (side = Right).
     /// A timeout of `None` means wait forever.
     BlockingPop {
          side: Side,
          keys: Vec<Vec<u8>>,
          timeout: Option<Duration>,
     },
}

/// The command is unknown or has the wrong arguments.
/// The message is what we send back to the client, e.g. `ERR unknown command 'foo'`.
#[derive(Debug, PartialEq)]
pub struct CommandError(String);

impl fmt::Display for CommandError {
     fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
          write!(f, "{}", self.0)
     }
}

impl std::error::Error for CommandError {}

impl CommandError {
    /// The error reply we send to the client.
    pub fn into_frame(self) -> Frame {
        Frame::Error(self.0)
    }
}

impl Command {
     pub fn from_frame(frame: Frame) -> Result<Command, CommandError> {
          let words = into_words(frame)?;
          let Some((name, args)) = words.split_first() else {
               return Err(CommandError("ERR empty command".into()));
          };

          // Command names are case-insensitive: PING, ping and PiNg are the same.
          let name = String::from_utf8_lossy(name);
          match name.to_lowercase().as_str() {
               "ping" => match args {
                    [] => Ok(Command::Ping(None)),
                    [message] => Ok(Command::Ping(Some(message.clone()))),
                    _ => Err(wrong_number_of_args("ping")),
               },
               "get" => match args {
                    [key] => Ok(Command::Get { key: key.clone() }),
                    _ => Err(wrong_number_of_args("get")),
               },
               "set" => match args {
                    [key, value] => Ok(Command::Set {
                         key: key.clone(),
                         value: value.clone(),
                    }),
                    // Real Redis would read extra words as options (EX, NX, ...).
                    // We don't support options, so we reject them like Redis
                    // rejects options it doesn't know.
                    [_, _, ..] => Err(CommandError("ERR syntax error".into())),
                    _ => Err(wrong_number_of_args("set")),
               },
               "exists" => match args {
                    [] => Err(wrong_number_of_args("exists")),
                    keys => Ok(Command::Exists {
                         keys: keys.to_vec(),
                    }),
               },
               "lpush" => parse_push(Side::Left, "lpush", args),
               "rpush" => parse_push(Side::Right, "rpush", args),
               "blpop" => parse_blocking_pop(Side::Left, "blpop", args),
               "brpop" => parse_blocking_pop(Side::Right, "brpop", args),
               "select" => match args {
                    [index] => Ok(Command::Select {
                         index: integer(index)?,
                    }),
                    _ => Err(wrong_number_of_args("select")),
               },
               _ => Err(CommandError(format!("ERR unknown command '{name}'"))),
          }
     }
}


/// Checks the frame is an array of bulk strings and returns those strings.
fn into_words(frame: Frame) -> Result<Vec<Vec<u8>>, CommandError> {
     let Frame::Array(items) = frame else {
          return Err(CommandError("ERR expected an array of bulk strings".into()));
     };
     items
          .into_iter()
          .map(|item| match item {
               Frame::Bulk(word) => Ok(word),
               _ => Err(CommandError("ERR expected an array of bulk strings".into())),
          })
          .collect()
}

/// LPUSH and RPUSH take the same arguments: a key, then at least one value.
fn parse_push(side: Side, name: &str, args: &[Vec<u8>]) -> Result<Command, CommandError> {
     match args {
          [key, values @ ..] if !values.is_empty() => Ok(Command::Push {
               side,
               key: key.clone(),
               values: values.to_vec(),
          }),
          _ => Err(wrong_number_of_args(name)),
     }
}

/// BLPOP and BRPOP take the same arguments: 1 to 5 keys, then a timeout in seconds.
fn parse_blocking_pop(side: Side, name: &str, args: &[Vec<u8>]) -> Result<Command, CommandError> {
     match args {
          [keys @ .., _] if keys.len() > MAX_BLOCKING_KEYS => Err(CommandError(format!(
               "ERR '{name}' can wait on at most {MAX_BLOCKING_KEYS} keys"
          ))),
          [keys @ .., seconds] if !keys.is_empty() => Ok(Command::BlockingPop {
               side,
               keys: keys.to_vec(),
               timeout: timeout(seconds)?,
          }),
          _ => Err(wrong_number_of_args(name)),
     }
}

/// Reads a timeout in seconds, like `"1.5"`. It may not be negative.
/// `"0"` means wait forever, which we write as `None`.
fn timeout(word: &[u8]) -> Result<Option<Duration>, CommandError> {
     let seconds: f64 = std::str::from_utf8(word)
          .ok()
          .and_then(|text| text.parse().ok())
          .filter(|number: &f64| number.is_finite())
          .ok_or_else(|| CommandError("ERR timeout is not a float or out of range".into()))?;
     if seconds < 0.0 {
          return Err(CommandError("ERR timeout is negative".into()));
     }
     if seconds == 0.0 {
          return Ok(None);
     }
     match Duration::try_from_secs_f64(seconds) {
          Ok(duration) => Ok(Some(duration)),
          Err(_) => Err(CommandError("ERR timeout is out of range".into())),
     }
}

/// Reads an argument like `"3"` as a number.
fn integer(word: &[u8]) -> Result<i64, CommandError> {
     std::str::from_utf8(word)
          .ok()
          .and_then(|text| text.parse().ok())
          .ok_or_else(|| CommandError("ERR value is not an integer or out of range".into()))
}

fn wrong_number_of_args(name: &str) -> CommandError {
     CommandError(format!(
          "ERR wrong number of arguments for '{name}' command"
     ))
}

#[cfg(test)]
mod tests {
     use super::*;

     /// Builds a frame the way a client sends it, e.g. `command(&["PING", "hi"])`.
     fn command(words: &[&str]) -> Frame {
          Frame::Array(
               words
                    .iter()
                    .map(|w| Frame::Bulk(w.as_bytes().to_vec()))
                    .collect(),
          )
     }

     fn error(message: &str) -> Result<Command, CommandError> {
          Err(CommandError(message.into()))
     }

     #[test]
     fn parses_ping() {
          assert_eq!(Command::from_frame(command(&["PING"])), Ok(Command::Ping(None)));
     }

     #[test]
     fn parses_ping_with_message() {
          assert_eq!(
               Command::from_frame(command(&["PING", "hello"])),
               Ok(Command::Ping(Some(b"hello".to_vec())))
          );
     }

     #[test]
     fn command_names_ignore_case() {
          assert_eq!(
               Command::from_frame(command(&["ping"])),
               Ok(Command::Ping(None))
          );
          assert_eq!(
               Command::from_frame(command(&["PiNg"])),
               Ok(Command::Ping(None))
          );
     }

     #[test]
     fn rejects_ping_with_too_many_args() {
          assert_eq!(
               Command::from_frame(command(&["PING", "a", "b"])),
               error("ERR wrong number of arguments for 'ping' command")
          );
     }

     #[test]
     fn parses_exists_with_one_or_more_keys() {
          assert_eq!(
               Command::from_frame(command(&["EXISTS", "a"])),
               Ok(Command::Exists {
                    keys: vec![b"a".to_vec()]
               })
          );
          assert_eq!(
               Command::from_frame(command(&["EXISTS", "a", "b", "a"])),
               Ok(Command::Exists {
                    keys: vec![b"a".to_vec(), b"b".to_vec(), b"a".to_vec()]
               })
          );
     }

     #[test]
     fn parses_lpush_and_rpush() {
          assert_eq!(
               Command::from_frame(command(&["LPUSH", "q", "a", "b"])),
               Ok(Command::Push {
                    side: Side::Left,
                    key: b"q".to_vec(),
                    values: vec![b"a".to_vec(), b"b".to_vec()]
               })
          );
          assert_eq!(
               Command::from_frame(command(&["rpush", "q", "a"])),
               Ok(Command::Push {
                    side: Side::Right,
                    key: b"q".to_vec(),
                    values: vec![b"a".to_vec()]
               })
          );
     }

     #[test]
     fn rejects_push_without_values() {
          assert_eq!(
               Command::from_frame(command(&["RPUSH", "q"])),
               error("ERR wrong number of arguments for 'rpush' command")
          );
          assert_eq!(
               Command::from_frame(command(&["LPUSH"])),
               error("ERR wrong number of arguments for 'lpush' command")
          );
     }

     #[test]
     fn parses_blpop_and_brpop() {
          assert_eq!(
               Command::from_frame(command(&["BLPOP", "q", "0"])),
               Ok(Command::BlockingPop {
                    side: Side::Left,
                    keys: vec![b"q".to_vec()],
                    timeout: None
               })
          );
          assert_eq!(
               Command::from_frame(command(&["brpop", "q", "1.5"])),
               Ok(Command::BlockingPop {
                    side: Side::Right,
                    keys: vec![b"q".to_vec()],
                    timeout: Some(Duration::from_millis(1500))
               })
          );
     }

     #[test]
     fn blpop_takes_up_to_5_keys() {
          assert_eq!(
               Command::from_frame(command(&["BLPOP", "a", "b", "c", "d", "e", "0"])),
               Ok(Command::BlockingPop {
                    side: Side::Left,
                    keys: vec![
                         b"a".to_vec(),
                         b"b".to_vec(),
                         b"c".to_vec(),
                         b"d".to_vec(),
                         b"e".to_vec()
                    ],
                    timeout: None
               })
          );
          assert_eq!(
               Command::from_frame(command(&["BLPOP", "a", "b", "c", "d", "e", "f", "0"])),
               error("ERR 'blpop' can wait on at most 5 keys")
          );
     }

     #[test]
     fn rejects_blocking_pop_with_bad_args() {
          assert_eq!(
               Command::from_frame(command(&["BLPOP", "q"])),
               error("ERR wrong number of arguments for 'blpop' command")
          );
          assert_eq!(
               Command::from_frame(command(&["BLPOP", "q", "soon"])),
               error("ERR timeout is not a float or out of range")
          );
          assert_eq!(
               Command::from_frame(command(&["BRPOP", "q", "-1"])),
               error("ERR timeout is negative")
          );
     }

     #[test]
     fn parses_select() {
          assert_eq!(
               Command::from_frame(command(&["SELECT", "3"])),
               Ok(Command::Select { index: 3 })
          );
     }

     #[test]
     fn rejects_select_with_bad_args() {
          assert_eq!(
               Command::from_frame(command(&["SELECT", "two"])),
               error("ERR value is not an integer or out of range")
          );
          assert_eq!(
               Command::from_frame(command(&["SELECT"])),
               error("ERR wrong number of arguments for 'select' command")
          );
     }

     #[test]
     fn parses_get() {
          assert_eq!(
               Command::from_frame(command(&["GET", "name"])),
               Ok(Command::Get {
                    key: b"name".to_vec()
               })
          );
     }

     #[test]
     fn parses_set() {
          assert_eq!(
               Command::from_frame(command(&["SET", "name", "Ada"])),
               Ok(Command::Set {
                    key: b"name".to_vec(),
                    value: b"Ada".to_vec()
               })
          );
     }

     #[test]
     fn rejects_empty_command() {
          assert_eq!(
               Command::from_frame(command(&[])),
               error("ERR empty command")
          );
     }

     #[test]
     fn rejects_exists_without_keys() {
          assert_eq!(
               Command::from_frame(command(&["EXISTS"])),
               error("ERR wrong number of arguments for 'exists' command")
          );
     }

     #[test]
     fn rejects_frames_that_are_not_an_array_of_bulk_strings() {
          let not_array = Frame::Simple("PING".into());
          let not_bulk = Frame::Array(vec![Frame::Integer(1)]);
          let expected = error("ERR expected an array of bulk strings");

          assert_eq!(Command::from_frame(not_array), expected);
          assert_eq!(Command::from_frame(not_bulk), expected);
     }

     #[test]
     fn rejects_get_with_wrong_number_of_args() {
          let expected = error("ERR wrong number of arguments for 'get' command");
          assert_eq!(Command::from_frame(command(&["GET"])), expected);
          assert_eq!(Command::from_frame(command(&["GET", "a", "b"])), expected);
     }

     #[test]
     fn rejects_set_options() {
          assert_eq!(
               Command::from_frame(command(&["SET", "name", "Ada", "EX", "10"])),
               error("ERR syntax error")
          );
     }

     #[test]
     fn rejects_unknown_command() {
          assert_eq!(
               Command::from_frame(command(&["FLY", "away"])),
               error("ERR unknown command 'FLY'")
          );
     }
}
