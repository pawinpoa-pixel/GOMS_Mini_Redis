mod cli;

use clap::Parser;
use Mini_Redis::connection::Connection;
use Mini_Redis::command::Command;
use Mini_Redis::execute::execute;
use Mini_Redis::db::Databases;
use Mini_Redis::session::Session;
use tokio::net::{TcpListener, TcpStream};

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let args = cli::Args::parse();
    let address = format!("127.0.0.1:{}", args.port);

    let listener = TcpListener::bind(&address).await?;
    println!("listening on {address}");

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