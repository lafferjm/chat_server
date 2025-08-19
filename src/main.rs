use std::net::{SocketAddr, TcpListener, TcpStream};
use std::thread;
use std::io::{BufRead, BufReader, Write};
use std::sync::{Arc, Mutex};

fn lock_connections(
    connections:  &'_ Arc<Mutex<Vec<(SocketAddr, TcpStream)>>>
) -> std::io::Result<std::sync::MutexGuard<'_, Vec<(SocketAddr, TcpStream)>>> {
    connections.lock().map_err(|_| {
        std::io::Error::new(std::io::ErrorKind::Other, "error locking mutex")
    })
}

fn add_connection(
    connections: &Arc<Mutex<Vec<(SocketAddr, TcpStream)>>>,
    addr: SocketAddr,
    stream: &TcpStream
) -> std::io::Result<()> {
    let mut cons = lock_connections(connections)?;
    cons.push((addr, stream.try_clone()?));
    Ok(())
}

fn remove_connection(
    connections: &Arc<Mutex<Vec<(SocketAddr, TcpStream)>>>,
    addr: SocketAddr
) -> std::io::Result<()> {
    let mut cons = lock_connections(connections)?;
    cons.retain(|(a, _)| *a != addr);
    Ok(())
}

fn handle_client(stream: TcpStream, connections: Arc<Mutex<Vec<(SocketAddr, TcpStream)>>>) -> std::io::Result<()> {
    println!("New client connected...");

    {
        let addr = stream.peer_addr()?;
        add_connection(&connections, addr, &stream)?;
    }

    // get peer_addr first, otherwise bufreader takes ownership and we have problems
    let peer_addr = stream.peer_addr()?;
    let reader = BufReader::new(stream);

    for line in reader.lines() {
        let line = line?;
        println!("Line: {}", line);

        let mut cons = lock_connections(&connections)?;
        for (addr, connection) in cons.iter_mut() {
            if peer_addr == *addr {
                continue;
            }
            connection.write_all(line.as_bytes())?;
            connection.write_all(b"\n")?;
        }
    }

    println!("Client disconnected...");

    remove_connection(&connections, peer_addr)?;

    Ok(())
}

fn main() -> std::io::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:7878")?;

    let connections: Arc<Mutex<Vec<(SocketAddr, TcpStream)>>> = Arc::new(Mutex::new(Vec::new()));

    for stream in listener.incoming() {
        match stream {
            Ok(stream) => {
                let connections = Arc::clone(&connections);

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
