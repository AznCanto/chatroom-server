use std::{env, error::Error};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    sync::broadcast,
};

const CHANNEL_CAPACITY: usize = 100;

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let address = env::var("CHATROOM_ADDR").unwrap_or_else(|_| "127.0.0.1:8080".to_owned());
    let listener = TcpListener::bind(&address).await?;
    let (messages, _) = broadcast::channel(CHANNEL_CAPACITY);

    println!("Chat server listening on {}", listener.local_addr()?);

    loop {
        tokio::select! {
            connection = listener.accept() => {
                let (stream, peer) = connection?;
                let messages = messages.clone();
                tokio::spawn(async move {
                    if let Err(error) = handle_client(stream, messages).await {
                        eprintln!("Client {peer} disconnected with error: {error}");
                    }
                });
            }
            signal = tokio::signal::ctrl_c() => {
                signal?;
                println!("Shutting down chat server");
                break;
            }
        }
    }

    Ok(())
}

async fn handle_client(
    stream: TcpStream,
    messages: broadcast::Sender<String>,
) -> Result<(), Box<dyn Error + Send + Sync>> {
    let (reader, mut writer) = stream.into_split();
    let mut lines = BufReader::new(reader).lines();

    writer.write_all(b"Enter your name: ").await?;
    let Some(name) = lines.next_line().await? else {
        return Ok(());
    };
    let name = name.trim().to_owned();
    if name.is_empty() {
        writer.write_all(b"Name cannot be empty.\n").await?;
        return Ok(());
    }

    writer
        .write_all(b"Connected. Type /quit to leave.\n")
        .await?;
    let mut incoming = messages.subscribe();
    let _ = messages.send(format!("* {name} joined the chat"));

    loop {
        tokio::select! {
            line = lines.next_line() => {
                let Some(line) = line? else {
                    break;
                };
                let line = line.trim();
                if line == "/quit" {
                    break;
                }
                if !line.is_empty() {
                    let _ = messages.send(format!("{name}: {line}"));
                }
            }
            message = incoming.recv() => {
                match message {
                    Ok(message) => {
                        writer.write_all(message.as_bytes()).await?;
                        writer.write_all(b"\n").await?;
                    }
                    Err(broadcast::error::RecvError::Lagged(skipped)) => {
                        eprintln!("Client {name} missed {skipped} chat messages");
                    }
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }
        }
    }

    let _ = messages.send(format!("* {name} left the chat"));
    Ok(())
}
