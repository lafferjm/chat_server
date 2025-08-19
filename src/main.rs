use std::net::{SocketAddr, TcpListener, TcpStream};
use std::thread;
use std::io::{BufRead, BufReader, Write};
use std::sync::{Arc, Mutex};

fn handle_client(stream: TcpStream, connections: Arc<Mutex<Vec<(SocketAddr, TcpStream)>>>) -> std::io::Result<()> {
    println!("New client connected...");

    {
        let addr = stream.peer_addr()?;

        let mut cons = connections.lock().map_err(|_| {
            std::io::Error::new(std::io::ErrorKind::Other, "error locking mutex")
        })?;
        cons.push((addr, stream.try_clone()?));
    }

    // get peer_addr first, otherwise bufreader takes ownership and we have problems
    let peer_addr = stream.peer_addr()?;
    let reader = BufReader::new(stream);

    for line in reader.lines() {
        let line = line?;
        println!("Line: {}", line);

        let mut cons = connections.lock().map_err(|_| {
            std::io::Error::new(std::io::ErrorKind::Other, "error locking mutex")
        })?;
        for (addr, connection) in cons.iter_mut() {
            if peer_addr == *addr {
                continue;
            }

            if let Err(e) = connection.write_all(line.as_bytes()).and_then(|_| connection.write_all(b"\n")) {
                eprintln!("Error reading line: {}", e);
            }
        }
    }

    println!("Client disconnected...");

    let mut cons = connections.lock().map_err(|_| {
        std::io::Error::new(std::io::ErrorKind::Other, "error locking mutex")
    })?;
    cons.retain(|(addr, _)| *addr != peer_addr);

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
