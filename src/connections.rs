use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::io::AsyncWriteExt;
use tokio::net::tcp::OwnedWriteHalf;
use tokio::sync::Mutex;

#[derive(Clone)]
pub struct Connections {
    connections: Arc<Mutex<HashMap<SocketAddr, (String, Arc<Mutex<OwnedWriteHalf>>)>>>,
}

impl Connections {
    pub fn new() -> Self {
        Self {
            connections: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub async fn add(&self, addr: SocketAddr, stream: OwnedWriteHalf, nickname: String) {
        let wrapped = Arc::new(Mutex::new(stream));
        let mut cons = self.connections.lock().await;
        cons.insert(addr, (nickname, wrapped));
    }

    pub async fn remove(&self, addr: SocketAddr) {
        let mut cons = self.connections.lock().await;
        cons.remove(&addr);
    }

    pub async fn broadcast(&self, from: SocketAddr, msg: &str) {
        let cons = self.connections.lock().await;

        let nickname = if let Some((nick, _)) = cons.get(&from) {
            nick.clone()
        } else {
            "unknown".to_string()
        };

        for (addr, val) in cons.iter() {
            if *addr == from {
                continue;
            }

            let (_, conn) = val;
            let addr = *addr;
            let conn = Arc::clone(conn);
            let msg = format!("{nickname}: {msg}\n");

            tokio::spawn(async move {
                let mut guard = conn.lock().await;
                if let Err(e) = guard.write_all(msg.as_bytes()).await {
                    eprintln!("error writing to {}: {}", addr, e);
                }
            });
        }
    }
}
