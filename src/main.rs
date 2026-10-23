use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

const ADDRESS: &str = "127.0.0.1:6379";

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let listener = TcpListener::bind(ADDRESS).await?;
    println!("listening on {ADDRESS}");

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

/// For now, answer every message with PONG.
/// Later steps will actually read the command.
async fn handle_client(mut socket: TcpStream) -> std::io::Result<()> {
    let mut buf = [0u8; 1024];

    loop {
        let n = socket.read(&mut buf).await?;
        if n == 0 {
            return Ok(()); // the client closed the connection
        }
        socket.write_all(b"+PONG\r\n").await?;
    }
}