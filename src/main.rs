use std::net::{TcpListener, TcpStream};
use std::thread;
use std::io::{BufRead, BufReader, Write};
use std::sync::{Arc, Mutex};

fn handle_client(stream: TcpStream, connections: Arc<Mutex<Vec<TcpStream>>>) {
    println!("New client connected...");
    connections.lock().unwrap().push(stream.try_clone().unwrap());

    let reader = BufReader::new(stream);
    for line in reader.lines() {
        match line {
            Ok(line) => {
                println!("Line: {}", line);
                let mut cons = connections.lock().unwrap();
                for connection in cons.iter_mut() {
                    connection.write_all(line.as_bytes()).unwrap();
                    connection.write_all(b"\n").unwrap();
                }
            }
            Err(e) => {
                println!("Error ready message: {}", e);
            }
        }
    }

    println!("Client disconnected...");
}

fn main() -> std::io::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:7878")?;

    let connections: Arc<Mutex<Vec<TcpStream>>> = Arc::new(Mutex::new(Vec::new()));

    for stream in listener.incoming() {
        match stream {
            Ok(stream) => {
                let connections = Arc::clone(&connections);

                thread::spawn(move || {
                    handle_client(stream, connections);
                });
            }
            Err(e) => {
                println!("connection failed: {}", e);
            }
        }
    }

    Ok(())
}
