mod connections;

use std::io::{BufRead, BufReader, Result};
use std::net::{ TcpListener, TcpStream};
use std::thread;
use connections::Connections;

fn handle_client(stream: TcpStream, connections: Connections) -> Result<()> {
    println!("New client connected...");

    let peer_addr = stream.peer_addr()?;
    connections.add(peer_addr, &stream)?;

    let reader = BufReader::new(stream);

    for line in reader.lines() {
        let line = line?;
        println!("Line: {}", line);

        connections.broadcast(peer_addr, line.as_str());
    }

    println!("Client disconnected...");

    connections.remove(peer_addr)?;

    Ok(())
}

fn main() -> std::io::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:7878")?;

    let connections = Connections::new();

    for stream in listener.incoming() {
        match stream {
            Ok(stream) => {
                let connections = connections.clone();

                thread::spawn(move || {
                    if let Err(e) = handle_client(stream, connections) {
                        eprintln!("Client handle error: {}", e);
                    }
                });
            }
            Err(e) => {
                eprintln!("connection failed: {}", e);
            }
        }
    }

    Ok(())
}
