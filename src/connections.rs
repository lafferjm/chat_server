use std::io::Write;
use std::net::{SocketAddr, TcpStream};
use std::sync::{Arc, Mutex};

#[derive(Clone)]
pub struct Connections {
    connections: Arc<Mutex<Vec<(SocketAddr, TcpStream)>>>,
}

impl Connections {
    pub fn new() -> Self {
        Self {
            connections: Arc::new(Mutex::new(Vec::new())),
        }
    }

    pub fn add(&self, addr: SocketAddr, stream: &TcpStream) -> std::io::Result<()> {
        let mut cons = self
            .connections
            .lock()
            .map_err(|_| std::io::Error::new(std::io::ErrorKind::Other, "error locking mutex"))?;
        cons.push((addr, stream.try_clone()?));
        Ok(())
    }

    pub fn remove(&self, addr: SocketAddr) -> std::io::Result<()> {
        let mut cons = self
            .connections
            .lock()
            .map_err(|_| std::io::Error::new(std::io::ErrorKind::Other, "error locking mutex"))?;
        cons.retain(|(a, _)| *a != addr);
        Ok(())
    }

    pub fn broadcast(&self, from: SocketAddr, msg: &str) {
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
