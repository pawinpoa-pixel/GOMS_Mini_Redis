//! Runs a command and builds the reply to send back.

use crate::command::Command;
use crate::db::Db;
use crate::frame::Frame;

pub fn execute(command: Command, db: &Db) -> Frame {
    match command {
        Command::Ping(None) => Frame::Simple("PONG".into()),
        Command::Ping(Some(message)) => Frame::Bulk(message),
        Command::Get { key } => match db.get(&key) {
            Some(value) => Frame::Bulk(value),
            None => Frame::Null,
        },
        Command::Set { key, value } => {
            db.set(key, value);
            Frame::Simple("OK".into())
        }
        Command::Exists { keys } => Frame::Integer(db.count_existing(&keys) as i64),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn get(key: &str) -> Command {
        Command::Get {
            key: key.as_bytes().to_vec(),
        }
    }

    fn set(key: &str, value: &str) -> Command {
        Command::Set {
            key: key.as_bytes().to_vec(),
            value: value.as_bytes().to_vec(),
        }
    }

    #[test]
    fn ping_replies_pong() {
        assert_eq!(
            execute(Command::Ping(None), &Db::new()),
            Frame::Simple("PONG".into())
        );
    }

    #[test]
    fn ping_with_message_echoes_it() {
        let reply = execute(Command::Ping(Some(b"hello".to_vec())), &Db::new());
        assert_eq!(reply, Frame::Bulk(b"hello".to_vec()));
    }

    #[test]
    fn get_missing_key_replies_null() {
        assert_eq!(execute(get("name"), &Db::new()), Frame::Null);
    }

    #[test]
    fn set_replies_ok_and_get_returns_the_value() {
        let db = Db::new();
        assert_eq!(execute(set("name", "Ada"), &db), Frame::Simple("OK".into()));
        assert_eq!(execute(get("name"), &db), Frame::Bulk(b"Ada".to_vec()));
    }
}
