use std::net::{TcpListener, TcpStream};
use std::thread;
use std::io::{BufRead, BufReader};

fn handle_client(stream: TcpStream) {
    println!("New client connected...");

    let reader = BufReader::new(stream);
    for line in reader.lines() {
        match line {
            Ok(line) => {
                println!("Line: {}", line);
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

    for stream in listener.incoming() {
        match stream {
            Ok(stream) => {
                thread::spawn(move || {
                    handle_client(stream);
                });
            }
            Err(e) => {
                println!("connection failed: {}", e);
            }
        }
    }

    Ok(())
}
