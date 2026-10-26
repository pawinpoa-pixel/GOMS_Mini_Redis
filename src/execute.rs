//! Runs a command and builds the reply to send back.

use crate::command::Command;
use crate::frame::Frame;

pub fn execute(command: Command) -> Frame {
    match command {
        Command::Ping(None) => Frame::Simple("PONG".into()),
        Command::Ping(Some(message)) => Frame::Bulk(message),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ping_replies_pong() {
        assert_eq!(execute(Command::Ping(None)), Frame::Simple("PONG".into()));
    }

    #[test]
    fn ping_with_message_echoes_it() {
        let reply = execute(Command::Ping(Some(b"hello".to_vec())));
        assert_eq!(reply, Frame::Bulk(b"hello".to_vec()));
    }
}
