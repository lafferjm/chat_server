use std::net::SocketAddr;
use std::sync::Arc;
use tokio::io::AsyncWriteExt;
use tokio::net::tcp::OwnedWriteHalf;
use tokio::net::TcpStream;
use tokio::sync::Mutex;

#[derive(Clone)]
pub struct Connections {
    connections: Arc<Mutex<Vec<(SocketAddr, Arc<Mutex<OwnedWriteHalf>>)>>>,
}

impl Connections {
    pub fn new() -> Self {
        Self {
            connections: Arc::new(Mutex::new(Vec::new())),
        }
    }

    pub async fn add(&self, addr: SocketAddr, stream: OwnedWriteHalf) {
        let wrapped = Arc::new(Mutex::new(stream));
        let mut cons = self.connections.lock().await;
        cons.push((addr, wrapped));
    }

    pub async fn remove(&self, addr: SocketAddr) {
        let mut cons = self.connections.lock().await;
        cons.retain(|(a, _)| *a != addr);
    }

    pub async fn broadcast(&self, from: SocketAddr, msg: &str) {
        let mut cons = self.connections.lock().await;

        cons.retain_mut(|(addr, conn)| {
            if *addr == from {
                return true;
            }

            let addr = *addr;
            let conn = Arc::clone(conn);
            let msg = format!("{msg}\n");

            tokio::spawn(async move {
                let mut guard = conn.lock().await;
                if let Err(e) = guard.write_all(msg.as_bytes()).await {
                    eprintln!("error writing to {}: {}", addr, e);
                }
            });

            true
        })
    }
}
