
use std::io::{BufRead, BufReader, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::thread;

// Store each member's username and connection
struct Member {
    username: String,
    stream: Arc<Mutex<TcpStream>>,
}

// Shared membership list
type Members = Arc<Mutex<Vec<Member>>>;

// Display all usernames currently in the chatroom
fn print_members(members: &Members) {
    let list = members.lock().unwrap();

    println!("\nCurrent members:");

    if list.is_empty() {
        println!("  No members connected.");
    } else {
        for member in list.iter() {
            println!("  - {}", member.username);
        }
    }

    println!();
}

// Send a status code to a client
fn send_status(
    stream: &Arc<Mutex<TcpStream>>,
    code: u16,
) {
    let response = format!("{}\r\n", code);

    let mut writer = stream.lock().unwrap();

    if let Err(error) = writer.write_all(response.as_bytes()) {
        eprintln!("Error sending status: {}", error);
    }
}

// Announce a new member to everyone in the room
fn broadcast_joined(username: &str, members: &Members) {
    let message = format!("JOINED {}\r\n", username);

    // Copy the stream references so we don't hold
    // the membership lock while sending messages
    let recipients: Vec<Arc<Mutex<TcpStream>>> = {
        let list = members.lock().unwrap();

        list.iter()
            .map(|member| Arc::clone(&member.stream))
            .collect()
    };

    for recipient in recipients {
        let mut writer = recipient.lock().unwrap();

        if let Err(error) = writer.write_all(message.as_bytes()) {
            eprintln!("Error broadcasting JOINED: {}", error);
        }
    }
}

fn broadcast_exited(username: &str, members: &Members) {
    let message = format!("LEFT {}\r\n", username);

    // Copy the stream references so we don't hold
    // the membership lock while sending messages
    let recipients: Vec<Arc<Mutex<TcpStream>>> = {
        let list = members.lock().unwrap();

        list.iter()
            .map(|member| Arc::clone(&member.stream))
            .collect()
    };

    for recipient in recipients {
        let mut writer = recipient.lock().unwrap();

        if let Err(error) = writer.write_all(message.as_bytes()) {
            eprintln!("Error broadcasting EXITED: {}", error);
        }
    }
}

// Validate and add a username
fn add_member(
    username: &str,
    stream: &Arc<Mutex<TcpStream>>,
    members: &Members,
) -> u16 {
    // 104 - Username missing or empty
    if username.is_empty() {
        return 104;
    }

    // 102 - Username longer than 16 characters
    if username.chars().count() > 16 {
        return 102;
    }

    // 103 - Username contains invalid characters
    if !username.chars().all(|c| c.is_ascii_alphanumeric()) {
        return 103;
    }

    // Lock the list to check and insert atomically
    let mut list = members.lock().unwrap();

    // 101 - Username already exists
    if list.iter().any(|member| member.username == username) {
        return 101;
    }

    list.push(Member {
        username: username.to_string(),
        stream: Arc::clone(stream),
    });

    println!("{} joined the chatroom.", username);

    // Release lock before printing
    drop(list);

    print_members(members);

    // 100 - Join successful
    100
}

// Remove a username from the chatroom
fn remove_member(username: &str, members: &Members) {
    let mut list = members.lock().unwrap();

    list.retain(|member| member.username != username);

    println!("{} left the chatroom.", username);

    drop(list);

    print_members(members);
}


fn broadcast_public(
    username: &str,
    message: &str,
    members: &Members,
) {
    let response = format!(
        "PUBLIC {} {}\r\n",
        username, message
    );

    // Get all connected clients
    let recipients: Vec<Arc<Mutex<TcpStream>>> = {
        let list = members.lock().unwrap();

        list.iter()
            .map(|member| Arc::clone(&member.stream))
            .collect()
    };

    // Send to everyone, including the sender
    for recipient in recipients {
        let mut stream = recipient.lock().unwrap();

        if let Err(error) =
            stream.write_all(response.as_bytes())
        {
            eprintln!("Broadcast error: {}", error);
        }
    }
}


fn send_private(
    from: &str,
    to: &str,
    message: &str,
    members: &Members,
) -> u16 {
    // 403 - Invalid recipient username
    if to.is_empty()
        || to.chars().count() > 16
        || !to.chars().all(|c| c.is_ascii_alphanumeric())
    {
        return 403;
    }

    // 500 - Message contains CR or LF
    if message.contains('\r') || message.contains('\n') {
        return 500;
    }

    // 402 - Message is too long
    if message.chars().count() > 1000 {
        return 402;
    }

    // Find the recipient
    let recipient = {
        let list = members.lock().unwrap();

        list.iter()
            .find(|member| member.username == to)
            .map(|member| Arc::clone(&member.stream))
    };

    let recipient = match recipient {
        Some(stream) => stream,
        None => return 401,
    };

    // Send the private message
    let response = format!(
        "PRIVATE {} {}\r\n",
        from, message
    );

    let mut stream = recipient.lock().unwrap();

    if let Err(error) = stream.write_all(response.as_bytes()) {
        eprintln!("Private message error: {}", error);
    }

    400
}



// Handle an individual client connection
fn handle_client(stream: TcpStream, members: Members) {
    // Get client IP address and port
    let address = match stream.peer_addr() {
        Ok(addr) => addr,
        Err(error) => {
            eprintln!("Could not get client address: {}", error);
            return;
        }
    };

    println!("Client connected: {}", address);

    // Create a writable connection
    let writer = match stream.try_clone() {
        Ok(writer) => Arc::new(Mutex::new(writer)),
        Err(error) => {
            eprintln!("Could not clone stream: {}", error);
            return;
        }
    };

    // Create reader for incoming messages
    let mut reader = BufReader::new(stream);

    // Username for this client
    let mut current_user: Option<String> = None;

    loop {
        let mut message = String::new();

        match reader.read_line(&mut message) {
            Ok(0) => {
                println!("Client disconnected: {}", address);
                break;
            }

            Ok(_) => {
                println!("Received from {}: {:?}", address, message);

                // Require CRLF
                if !message.ends_with("\r\n") {
                    println!("Invalid message: missing CRLF.");
                    continue;
                }

                // Remove CRLF
                let command = message
                    .strip_suffix("\r\n")
                    .unwrap();

                // JOIN command
                if command == "JOIN" || command.starts_with("JOIN ") {
                    if current_user.is_some() {
                        println!("Client has already joined.");
                        // The supplied protocol does not define
                        // a status for repeated JOIN commands.
                        continue;
                    }

                    // Extract username without trimming spaces
                    let username = command
                        .strip_prefix("JOIN")
                        .unwrap()
                        .strip_prefix(' ')
                        .unwrap_or("");

                    // Validate and attempt to join
                    let status = add_member(
                        username,
                        &writer,
                        &members,
                    );

                    // Send the status to the joining client
                    send_status(&writer, status);

                    println!("JOIN status: {}", status);

                    if status == 100 {
                        current_user = Some(username.to_string());

                        // Announce the new user to everyone
                        broadcast_joined(username, &members);
                    }
                }

                // PUBLIC command
                else if command == "PUBLIC" || command.starts_with("PUBLIC ") {

                    // Only joined clients can send messages
                    if let Some(username) = &current_user {

                        // Get everything after "PUBLIC "
                        let text = command
                            .strip_prefix("PUBLIC ")
                            .unwrap_or("");

                        // Check for carriage return or line feed
                        if text.contains('\r') || text.contains('\n') {
                            send_status(&writer, 500);
                        }

                        // Check message length
                        else if text.chars().count() > 1000 {
                            send_status(&writer, 301);
                        }

                        // Message accepted
                        else {
                            send_status(&writer, 300);

                            broadcast_public(
                                username,
                                text,
                                &members,
                            );

                            println!(
                                "{} sent: {}",
                                username, text
                            );
                        }
                    } else {
                        println!("Client must JOIN before sending PUBLIC.");
                        // Use the protocol's not-in-room status
                        // when that section is available.
                    }
                }

                // PRIVATE command
                else if command == "PRIVATE" || command.starts_with("PRIVATE ") {
                    if let Some(username) = &current_user {
                        let content = command
                            .strip_prefix("PRIVATE ")
                            .unwrap_or("");

                        let (to, text) = match content.split_once(' ') {
                            Some((to, text)) => (to, text),
                            None => (content, ""),
                        };

                        let status = send_private(
                            username,
                            to,
                            text,
                            &members,
                        );

                        send_status(&writer, status);

                        println!(
                            "PRIVATE from {} to {}: {} (status {})",
                            username, to, text, status
                        );
                    } else {
                        println!("Client must JOIN before sending PRIVATE.");
                    }
                }

                // EXIT command
                else if command == "EXIT" {
                    if let Some(username) = current_user.take() {
                        remove_member(&username, &members);
                        broadcast_exited(&username, &members);
                    }

                    println!("Client {} exited.", address);
                    break;
                }

                // Unknown command
                else {
                    println!("Unknown command: {}", command);
                    // Status for unknown commands is not
                    // defined in the supplied JOIN protocol.
                }
            }

            Err(error) => {
                eprintln!("Error reading from {}: {}", address, error);
                break;
            }
        }
    }

    // Remove user if connection closes unexpectedly
    if let Some(username) = current_user {
        remove_member(&username, &members);
        broadcast_exited(&username, &members);
    }
}

fn main() -> std::io::Result<()> {
    // Start TCP server on port 3500
    let listener = TcpListener::bind("0.0.0.0:3500")?;

    println!("Chatroom server running on port 3500...");
    println!("Waiting for clients...\n");

    // Shared membership list
    let members: Members = Arc::new(Mutex::new(Vec::new()));

    // Accept incoming connections
    for stream in listener.incoming() {
        match stream {
            Ok(stream) => {
                let members = Arc::clone(&members);

                // Separate thread for each client
                thread::spawn(move || {
                    handle_client(stream, members);
                });
            }

            Err(error) => {
                eprintln!("Connection error: {}", error);
            }
        }
    }

    Ok(())
}

// nc -c 146.86.118.36 3500