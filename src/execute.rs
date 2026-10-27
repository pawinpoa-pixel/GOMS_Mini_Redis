//! Runs a command and builds the reply to send back.

use crate::command::Command;
use crate::frame::Frame;
use crate::session::Session;

pub fn execute(command: Command, session: &mut Session) -> Frame {
    match command {
        Command::Ping(None) => Frame::Simple("PONG".into()),
        Command::Ping(Some(message)) => Frame::Bulk(message),
        Command::Get { key } => match session.db().get(&key) {
            Some(value) => Frame::Bulk(value),
            None => Frame::Null,
        },
        Command::Set { key, value } => {
            session.db().set(key, value);
            Frame::Simple("OK".into())
        }
        Command::Exists { keys } => Frame::Integer(session.db().count_existing(&keys) as i64),
        Command::Select { index } => match session.select(index) {
            Ok(()) => Frame::Simple("OK".into()),
            Err(message) => Frame::Error(message.into()),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::Databases;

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
}
