use std::io::{BufRead, BufReader, Result, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::thread;

#[derive(Clone)]
struct Connections {
    connections: Arc<Mutex<Vec<(SocketAddr, TcpStream)>>>,
}

impl Connections {
    fn new() -> Self {
        Self {
            connections: Arc::new(Mutex::new(Vec::new())),
        }
    }

    fn add(&self, addr: SocketAddr, stream: &TcpStream) -> Result<()> {
        let mut cons = self
            .connections
            .lock()
            .map_err(|_| std::io::Error::new(std::io::ErrorKind::Other, "error locking mutex"))?;
        cons.push((addr, stream.try_clone()?));
        Ok(())
    }

    fn remove(&self, addr: SocketAddr) -> Result<()> {
        let mut cons = self
            .connections
            .lock()
            .map_err(|_| std::io::Error::new(std::io::ErrorKind::Other, "error locking mutex"))?;
        cons.retain(|(a, _)| *a != addr);
        Ok(())
    }

    fn broadcast(&self, from: SocketAddr, msg: &str) {
        let mut cons = match self.connections.lock() {
            Ok(guard) => guard,
            Err(_) => return,
        };

        cons.retain_mut(|(addr, conn)| {
            if *addr == from {
                return true;
            }

            if let Err(e) = conn
                .write_all(msg.as_bytes())
                .and_then(|_| conn.write_all(b"\n"))
            {
                eprintln!("error writing to {}: {}", addr, e);
                return false;
            }
            return true;
        });
    }
}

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
