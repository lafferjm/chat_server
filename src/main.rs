mod connections;

use connections::Connections;
use std::io::{Result};

use tokio::net::{TcpListener, TcpStream};
use tokio::io::{AsyncBufReadExt, BufReader};

async fn handle_client(stream: TcpStream, connections: Connections) -> Result<()> {
    println!("New client connected...");

    let peer_addr = stream.peer_addr()?;
    let (reader, writer) = stream.into_split();
    connections.add(peer_addr, writer).await;

    let mut reader = BufReader::new(reader);
    let mut line = String::new();

    while reader.read_line(&mut line).await? != 0 {
        let msg = line.trim_end().to_string();
        println!("Line: {}", line);
        connections.broadcast(peer_addr, &msg).await;
        line.clear();
    }

    println!("Client disconnected...");

    connections.remove(peer_addr).await;

    Ok(())
}

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:7878").await?;

    let connections = Connections::new();

    loop {
        let (stream, addr) = listener.accept().await?;
        let cons = connections.clone();
        tokio::spawn(async move  {
            handle_client(stream, cons).await.unwrap()
        });
    }
}
