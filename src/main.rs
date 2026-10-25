mod cli;

use Mini_Redis::connection::Connection;
use Mini_Redis::frame::Frame;
use clap::Parser;
use tokio::net::{TcpListener, TcpStream};

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let args = cli::Args::parse();
    let address = format!("127.0.0.1:{}", args.port);

    let listener = TcpListener::bind(&address).await?;
    println!("listening on {address}");

    loop {
        let (socket, addr) = listener.accept().await?;
        println!("client connected: {addr}");

        // One task per client, so a slow client never blocks the others.
        tokio::spawn(async move {
            if let Err(e) = handle_client(socket).await {
                eprintln!("client {addr} error: {e}");
            }
            println!("client disconnected: {addr}");
        });
    }
}

async fn handle_client(socket: TcpStream) -> std::io::Result<()> {
    let mut connection = Connection::new(socket);

    while let Some(_frame) = connection.read_frame().await? {
        connection.write_frame(&Frame::Simple("PONG".into())).await?;
    }
    Ok(())
}