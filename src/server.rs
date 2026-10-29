//! The server itself: accepts clients and answers their commands.
//! (main.rs only reads the port and starts it.)

use crate::command::Command;
use crate::connection::Connection;
use crate::db::Databases;
use crate::execute::execute;
use crate::session::Session;
use tokio::net::{TcpListener, TcpStream};

/// Accepts clients on `listener` forever.
pub async fn run(listener: TcpListener) -> std::io::Result<()> {
    // One set of 16 databases for the whole server, shared by every client.
    let databases = Databases::new();

    loop {
        let (socket, addr) = listener.accept().await?;
        println!("client connected: {addr}");

        // One task per client, so a slow client never blocks the others.
        let databases = databases.clone();
        tokio::spawn(async move {
            if let Err(e) = handle_client(socket, databases).await {
                eprintln!("client {addr} error: {e}");
            }
            println!("client disconnected: {addr}");
        });
    }
}

/// Reads commands one at a time and answers each one.
async fn handle_client(socket: TcpStream, databases: Databases) -> std::io::Result<()> {
    let mut connection = Connection::new(socket);
    let mut session = Session::new(databases);

    while let Some(frame) = connection.read_frame().await? {
        let reply = match Command::from_frame(frame) {
            // Run the command, but stop if the client hangs up first. Only a
            // waiting BLPOP / BRPOP takes long enough for that to happen.
            // Stopping drops the BLPOP's ticket, which takes it out of the line.
            Ok(command) => tokio::select! {
                // `biased` checks the command first, so a command that's
                // already done always gets its reply.
                biased;
                reply = execute(command, &mut session) => reply,
                closed = connection.closed() => return closed,
            },
            // A bad command gets an error reply, but the client stays connected.
            Err(e) => e.into_frame(),
        };
        session.finish_command();
        connection.write_frame(&reply).await?;
    }
    Ok(())
}

/// A few tests that start a real server and talk to it over TCP, like redis-cli would.
#[cfg(test)]
mod tests {
    use super::*;
    use crate::frame::Frame;
    use std::{net::SocketAddr, time::Duration};

    /// Starts a server on a free port (port 0 means "any free port").
    async fn start_server() -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(run(listener));
        address
    }

    /// A test client is just a `Connection`, the same type the server uses.
    async fn connect(address: SocketAddr) -> Connection {
        Connection::new(TcpStream::connect(address).await.unwrap())
    }

    async fn send(client: &mut Connection, words: &[&str]) {
        let command = Frame::Array(words.iter().map(|w| bulk(w)).collect());
        client.write_frame(&command).await.unwrap();
    }

    /// Reads the next reply. Fails after 10 seconds instead of hanging forever.
    async fn reply(client: &mut Connection) -> Frame {
        let reply = tokio::time::timeout(Duration::from_secs(10), client.read_frame()).await;
        reply.expect("no reply in time").unwrap().expect("connection closed")
    }

    async fn call(client: &mut Connection, words: &[&str]) -> Frame {
        send(client, words).await;
        reply(client).await
    }

    fn bulk(text: &str) -> Frame {
        Frame::Bulk(text.as_bytes().to_vec())
    }

    /// Time for a client that just sent BLPOP to reach the server and join the line.
    const JOIN_TIME: Duration = Duration::from_millis(100);

    #[tokio::test]
    async fn basic_commands_over_tcp() {
        let mut client = connect(start_server().await).await;
        assert_eq!(call(&mut client, &["PING"]).await, Frame::Simple("PONG".into()));
        assert_eq!(call(&mut client, &["SET", "name", "Ada"]).await, Frame::Simple("OK".into()));
        assert_eq!(call(&mut client, &["GET", "name"]).await, bulk("Ada"));
        assert_eq!(call(&mut client, &["EXISTS", "name", "nobody"]).await, Frame::Integer(1));
        // A bad command gets an error, but the connection stays open.
        assert_eq!(call(&mut client, &["FLY"]).await, Frame::Error("ERR unknown command 'FLY'".into()));
        assert_eq!(call(&mut client, &["PING"]).await, Frame::Simple("PONG".into()));
    }

    #[tokio::test]
    async fn clients_share_data_unless_they_select_another_database() {
        let address = start_server().await;
        let (mut on_db_0, mut also_db_0, mut on_db_1) =
            (connect(address).await, connect(address).await, connect(address).await);
        call(&mut on_db_1, &["SELECT", "1"]).await;
        call(&mut on_db_0, &["SET", "name", "Ada"]).await;
        assert_eq!(call(&mut also_db_0, &["GET", "name"]).await, bulk("Ada"));
        assert_eq!(call(&mut on_db_1, &["GET", "name"]).await, Frame::Null);
    }

    #[tokio::test]
    async fn blpop_waits_for_a_push_from_another_client() {
        let address = start_server().await;
        let (mut waiter, mut pusher) = (connect(address).await, connect(address).await);
        send(&mut waiter, &["BLPOP", "empty", "q", "0"]).await;
        tokio::time::sleep(JOIN_TIME).await;
        assert_eq!(call(&mut pusher, &["RPUSH", "q", "hello"]).await, Frame::Integer(1));
        assert_eq!(reply(&mut waiter).await, Frame::Array(vec![bulk("q"), bulk("hello")]));
        // The item went straight to the waiter, so the list is gone.
        assert_eq!(call(&mut pusher, &["EXISTS", "q"]).await, Frame::Integer(0));
    }

    #[tokio::test]
    async fn a_client_that_disconnects_while_waiting_does_not_take_the_item() {
        let address = start_server().await;
        let (mut leaver, mut stayer) = (connect(address).await, connect(address).await);
        send(&mut leaver, &["BLPOP", "q", "0"]).await;
        tokio::time::sleep(JOIN_TIME).await;
        send(&mut stayer, &["BLPOP", "q", "0"]).await;
        tokio::time::sleep(JOIN_TIME).await;

        drop(leaver); // closes its connection while it is first in line
        tokio::time::sleep(JOIN_TIME).await;
        call(&mut connect(address).await, &["RPUSH", "q", "item"]).await;
        assert_eq!(reply(&mut stayer).await, Frame::Array(vec![bulk("q"), bulk("item")]));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_pushes_each_see_a_different_length() {
        // Pushes happen one at a time, so 10 clients x 20 pushes see exactly 1..=200.
        let address = start_server().await;
        let mut clients = Vec::new();
        for _ in 0..10 {
            clients.push(tokio::spawn(async move {
                let mut client = connect(address).await;
                let mut lengths = Vec::new();
                for _ in 0..20 {
                    // Any other reply is left out, which makes the check below fail.
                    if let Frame::Integer(length) = call(&mut client, &["RPUSH", "q", "x"]).await {
                        lengths.push(length);
                    }
                }
                lengths
            }));
        }
        let mut all = Vec::new();
        for client in clients {
            all.extend(client.await.unwrap());
        }
        all.sort();
        assert_eq!(all, (1..=200).collect::<Vec<i64>>());
    }
}
