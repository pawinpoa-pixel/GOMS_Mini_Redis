//! Runs a command and builds the reply to send back.

use crate::db::WrongType;
use crate::command::Command;
use crate::frame::Frame;
use crate::session::Session;

pub fn execute(command: Command, session: &mut Session) -> Frame {
    match command {
        Command::Ping(None) => Frame::Simple("PONG".into()),
        Command::Ping(Some(message)) => Frame::Bulk(message),
        Command::Get { key } => match session.db().get(&key) {
            Ok(Some(value)) => Frame::Bulk(value),
            Ok(None) => Frame::Null,
            Err(WrongType) => wrong_type(),
        },
        Command::Set { key, value } => {
            session.db().set(key, value);
            Frame::Simple("OK".into())
        }
        Command::Exists { keys } => Frame::Integer(session.db().count_existing(&keys) as i64),
        Command::Push { side, key, values } => match session.db().push(key, values, side) {
            Ok(length) => Frame::Integer(length as i64),
            Err(WrongType) => wrong_type(),
        },
        // The reply names the key too, because later BLPOP can wait on several keys.
        Command::BlockingPop { side, key } => match session.db().pop(&key, side) {
            Ok(Some(item)) => Frame::Array(vec![Frame::Bulk(key), Frame::Bulk(item)]),
            // Waiting for a push comes in the next step. Until then we give up
            // at once, like a timeout that has already run out.
            Ok(None) => Frame::NullArray,
            Err(WrongType) => wrong_type(),
        },
        Command::Select { index } => match session.select(index) {
            Ok(()) => Frame::Simple("OK".into()),
            Err(message) => Frame::Error(message.into()),
        },
    }
}

/// The error real Redis sends when a command meets the wrong kind of value.
fn wrong_type() -> Frame {
    Frame::Error("WRONGTYPE Operation against a key holding the wrong kind of value".into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::{Databases, Side};

    fn new_session() -> Session {
        Session::new(Databases::new())
    }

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
            execute(Command::Ping(None), &mut new_session()),
            Frame::Simple("PONG".into())
        );
    }

    #[test]
    fn ping_with_message_echoes_it() {
        let reply = execute(Command::Ping(Some(b"hello".to_vec())), &mut new_session());
        assert_eq!(reply, Frame::Bulk(b"hello".to_vec()));
    }

    #[test]
    fn get_missing_key_replies_null() {
        assert_eq!(execute(get("name"), &mut new_session()), Frame::Null);
    }

    #[test]
    fn set_replies_ok_and_get_returns_the_value() {
        let mut session = new_session();
        assert_eq!(execute(set("name", "Ada"), &mut session), Frame::Simple("OK".into()));
        assert_eq!(execute(get("name"), &mut session), Frame::Bulk(b"Ada".to_vec()));
    }

    #[test]
    fn clients_on_different_databases_do_not_see_each_others_keys() {
        let databases = Databases::new();
        let mut on_db_0 = Session::new(databases.clone());
        let mut on_db_1 = Session::new(databases);

        assert_eq!(
            execute(Command::Select { index: 1 }, &mut on_db_1),
            Frame::Simple("OK".into())
        );
        execute(set("name", "Ada"), &mut on_db_1);

        assert_eq!(execute(get("name"), &mut on_db_0), Frame::Null);
        assert_eq!(execute(get("name"), &mut on_db_1), Frame::Bulk(b"Ada".to_vec()));
    }

    #[test]
    fn select_out_of_range_replies_error() {
        assert_eq!(
            execute(Command::Select { index: 16 }, &mut new_session()),
            Frame::Error("ERR DB index is out of range".into())
        );
    }

    #[test]
    fn exists_replies_with_the_count() {
        let mut session = new_session();
        execute(set("name", "Ada"), &mut session);

        let exists = Command::Exists {
            keys: vec![b"name".to_vec(), b"age".to_vec(), b"name".to_vec()],
        };
        assert_eq!(execute(exists, &mut session), Frame::Integer(2));
    }

    fn rpush(key: &str, values: &[&str]) -> Command {
        Command::Push {
            side: Side::Right,
            key: key.as_bytes().to_vec(),
            values: values.iter().map(|v| v.as_bytes().to_vec()).collect(),
        }
    }

    #[test]
    fn push_replies_with_the_new_length() {
        let mut session = new_session();
        assert_eq!(
            execute(rpush("q", &["a", "b"]), &mut session),
            Frame::Integer(2)
        );
        assert_eq!(execute(rpush("q", &["c"]), &mut session), Frame::Integer(3));
    }

    #[test]
    fn mixing_strings_and_lists_replies_wrongtype() {
        let mut session = new_session();
        execute(rpush("q", &["a"]), &mut session);
        execute(set("name", "Ada"), &mut session);

        assert_eq!(execute(get("q"), &mut session), wrong_type());
        assert_eq!(execute(rpush("name", &["a"]), &mut session), wrong_type());
    }

    fn blocking_pop(side: Side, key: &str) -> Command {
        Command::BlockingPop {
            side,
            key: key.as_bytes().to_vec(),
        }
    }

    #[test]
    fn blpop_and_brpop_reply_with_the_key_and_the_item() {
        let mut session = new_session();
        execute(rpush("q", &["a", "b", "c"]), &mut session);

        assert_eq!(
            execute(blocking_pop(Side::Left, "q"), &mut session),
            Frame::Array(vec![Frame::Bulk(b"q".to_vec()), Frame::Bulk(b"a".to_vec())])
        );
        assert_eq!(
            execute(blocking_pop(Side::Right, "q"), &mut session),
            Frame::Array(vec![Frame::Bulk(b"q".to_vec()), Frame::Bulk(b"c".to_vec())])
        );
    }

    #[test]
    fn blocking_pop_on_an_empty_key_replies_null_array_for_now() {
        assert_eq!(
            execute(blocking_pop(Side::Left, "q"), &mut new_session()),
            Frame::NullArray
        );
    }
}
