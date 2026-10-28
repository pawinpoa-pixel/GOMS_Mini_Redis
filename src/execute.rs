//! Runs a command and builds the reply to send back.

use crate::db::{Db, Popped, Side, WrongType};
use crate::command::Command;
use crate::frame::Frame;
use crate::session::Session;
use std::time::Duration;

/// `async` because BLPOP / BRPOP may have to wait for a push.
/// Every other command finishes straight away.
pub async fn execute(command: Command, session: &mut Session) -> Frame {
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
        Command::BlockingPop { side, keys, timeout } => {
            blocking_pop(session.db(), side, &keys, timeout).await
        }
        Command::Select { index } => match session.select(index) {
            Ok(()) => Frame::Simple("OK".into()),
            Err(message) => Frame::Error(message.into()),
        },
    }
}

/// BLPOP / BRPOP: take an item now if there is one, or wait in line for a push.
async fn blocking_pop(db: &Db, side: Side, keys: &[Vec<u8>], timeout: Option<Duration>) -> Frame {
    let ticket = match db.pop_or_wait(keys, side) {
        Ok(Popped::Item(key, item)) => return key_and_item(key, item),
        Ok(Popped::Waiting(ticket)) => ticket,
        Err(WrongType) => return wrong_type(),
    };

    match ticket.wait(timeout).await {
        Some((key, item)) => key_and_item(key, item),
        // Timed out. Redis replies with a null array.
        None => Frame::NullArray,
    }
}

/// The reply names the key too, because BLPOP can wait on several keys.
fn key_and_item(key: Vec<u8>, item: Vec<u8>) -> Frame {
    Frame::Array(vec![Frame::Bulk(key), Frame::Bulk(item)])
}

/// The error real Redis sends when a command meets the wrong kind of value.
fn wrong_type() -> Frame {
    Frame::Error("WRONGTYPE Operation against a key holding the wrong kind of value".into())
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

    #[tokio::test]
    async fn ping_replies_pong() {
        assert_eq!(
            execute(Command::Ping(None), &mut new_session()).await,
            Frame::Simple("PONG".into())
        );
    }

    #[tokio::test]
    async fn ping_with_message_echoes_it() {
        let reply = execute(Command::Ping(Some(b"hello".to_vec())), &mut new_session()).await;
        assert_eq!(reply, Frame::Bulk(b"hello".to_vec()));
    }

    #[tokio::test]
    async fn get_missing_key_replies_null() {
        assert_eq!(execute(get("name"), &mut new_session()).await, Frame::Null);
    }

    #[tokio::test]
    async fn set_replies_ok_and_get_returns_the_value() {
        let mut session = new_session();
        assert_eq!(execute(set("name", "Ada"), &mut session).await, Frame::Simple("OK".into()));
        assert_eq!(execute(get("name"), &mut session).await, Frame::Bulk(b"Ada".to_vec()));
    }

    #[tokio::test]
    async fn clients_on_different_databases_do_not_see_each_others_keys() {
        let databases = Databases::new();
        let mut on_db_0 = Session::new(databases.clone());
        let mut on_db_1 = Session::new(databases);

        assert_eq!(
            execute(Command::Select { index: 1 }, &mut on_db_1).await,
            Frame::Simple("OK".into())
        );
        execute(set("name", "Ada"), &mut on_db_1).await;

        assert_eq!(execute(get("name"), &mut on_db_0).await, Frame::Null);
        assert_eq!(execute(get("name"), &mut on_db_1).await, Frame::Bulk(b"Ada".to_vec()));
    }

    #[tokio::test]
    async fn select_out_of_range_replies_error() {
        assert_eq!(
            execute(Command::Select { index: 16 }, &mut new_session()).await,
            Frame::Error("ERR DB index is out of range".into())
        );
    }

    #[tokio::test]
    async fn exists_replies_with_the_count() {
        let mut session = new_session();
        execute(set("name", "Ada"), &mut session).await;

        let exists = Command::Exists {
            keys: vec![b"name".to_vec(), b"age".to_vec(), b"name".to_vec()],
        };
        assert_eq!(execute(exists, &mut session).await, Frame::Integer(2));
    }

    fn rpush(key: &str, values: &[&str]) -> Command {
        Command::Push {
            side: Side::Right,
            key: key.as_bytes().to_vec(),
            values: values.iter().map(|v| v.as_bytes().to_vec()).collect(),
        }
    }

    #[tokio::test]
    async fn push_replies_with_the_new_length() {
        let mut session = new_session();
        assert_eq!(
            execute(rpush("q", &["a", "b"]), &mut session).await,
            Frame::Integer(2)
        );
        assert_eq!(execute(rpush("q", &["c"]), &mut session).await, Frame::Integer(3));
    }

    #[tokio::test]
    async fn mixing_strings_and_lists_replies_wrongtype() {
        let mut session = new_session();
        execute(rpush("q", &["a"]), &mut session).await;
        execute(set("name", "Ada"), &mut session).await;

        assert_eq!(execute(get("q"), &mut session).await, wrong_type());
        assert_eq!(execute(rpush("name", &["a"]), &mut session).await, wrong_type());
    }

    fn blpop(keys: &[&str], timeout: Option<Duration>) -> Command {
        Command::BlockingPop {
            side: Side::Left,
            keys: keys.iter().map(|k| k.as_bytes().to_vec()).collect(),
            timeout,
        }
    }

    fn brpop(key: &str) -> Command {
        Command::BlockingPop {
            side: Side::Right,
            keys: vec![key.as_bytes().to_vec()],
            timeout: None,
        }
    }

    fn key_and_item_reply(key: &str, item: &str) -> Frame {
        key_and_item(key.as_bytes().to_vec(), item.as_bytes().to_vec())
    }

    #[tokio::test]
    async fn blpop_and_brpop_reply_with_the_key_and_the_item() {
        let mut session = new_session();
        execute(rpush("q", &["a", "b", "c"]), &mut session).await;

        assert_eq!(execute(blpop(&["q"], None), &mut session).await, key_and_item_reply("q", "a"));
        assert_eq!(execute(brpop("q"), &mut session).await, key_and_item_reply("q", "c"));
    }

    #[tokio::test]
    async fn blpop_waits_for_a_push_from_another_client() {
        let databases = Databases::new();
        let mut waiting = Session::new(databases.clone());
        let mut pushing = Session::new(databases);

        // The waiting client runs in its own task, like a real client would.
        let blocked = tokio::spawn(async move { execute(blpop(&["q"], None), &mut waiting).await });
        // Give it a moment to join the line before we push.
        tokio::time::sleep(Duration::from_millis(50)).await;

        assert_eq!(execute(rpush("q", &["a"]), &mut pushing).await, Frame::Integer(1));
        assert_eq!(blocked.await.unwrap(), key_and_item_reply("q", "a"));
    }

    #[tokio::test]
    async fn blpop_on_several_keys_names_the_key_that_served_it() {
        let databases = Databases::new();
        let mut waiting = Session::new(databases.clone());
        let mut pushing = Session::new(databases);

        let blocked =
            tokio::spawn(async move { execute(blpop(&["x", "y", "z"], None), &mut waiting).await });
        tokio::time::sleep(Duration::from_millis(50)).await;

        execute(rpush("z", &["hello"]), &mut pushing).await;
        assert_eq!(blocked.await.unwrap(), key_and_item_reply("z", "hello"));
    }

    #[tokio::test]
    async fn blpop_times_out_with_a_null_array() {
        let reply = execute(blpop(&["q"], Some(Duration::from_millis(10))), &mut new_session()).await;
        assert_eq!(reply, Frame::NullArray);
    }
}
