mod cli;

use clap::Parser;
use Mini_Redis::connection::Connection;
use Mini_Redis::command::Command;
use Mini_Redis::execute::execute;
use Mini_Redis::db::Db;
use tokio::net::{TcpListener, TcpStream};

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let args = cli::Args::parse();
    let address = format!("127.0.0.1:{}", args.port);

    let listener = TcpListener::bind(&address).await?;
    println!("listening on {address}");

    // One store for the whole server, shared by every client.
    let db = Db::new();

    loop {
        let (socket, addr) = listener.accept().await?;
        println!("client connected: {addr}");

        // One task per client, so a slow client never blocks the others.
        let db = db.clone();
        tokio::spawn(async move {
            if let Err(e) = handle_client(socket, db).await {
                eprintln!("client {addr} error: {e}");
            }
            println!("client disconnected: {addr}");
        });
    }
}

/// Reads commands one at a time and answers each one.
async fn handle_client(socket: TcpStream, db: Db) -> std::io::Result<()> {
    let mut connection = Connection::new(socket);

    while let Some(frame) = connection.read_frame().await? {
        let reply = match Command::from_frame(frame) {
            Ok(command) => execute(command, &db),
            // A bad command gets an error reply, but the client stays connected.
            Err(e) => e.into_frame(),
        };
        connection.write_frame(&reply).await?;
    }
    Ok(())
}