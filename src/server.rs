use crate::chunk::get_chunk;
use crate::manifest::Manifest;
use crate::protocol::{ProtocolError, Response, decode_request, encode_response};
use std::io::{Read, Write};
use std::net::TcpListener;

pub fn run_server(listener: TcpListener, file: Vec<u8>, manifest: Manifest) -> std::io::Result<()> {
    for stream in listener.incoming() {
        let mut stream = match stream {
            Ok(data) => data,
            Err(_) => {
                eprintln!("Failed to connect to client");
                continue;
            }
        };
        println!("Client connected");
        // handle request
        let mut buffer = [0u8; 4];
        match stream.read_exact(&mut buffer) {
            Ok(()) => {}
            Err(error) => {
                eprintln!("Failed to read from stream: {}", error);
                continue;
            }
        }
        let chunk_index = decode_request(&buffer, manifest.chunk_count);
        let index: u32 = match chunk_index {
            Ok(index) => index,
            Err(error) => {
                let response = match error {
                    ProtocolError::InvalidIndex => Response::Err(1),
                    _ => Response::Err(2),
                };
                let payload = encode_response(&response);
                match payload {
                    Ok(data) => match stream.write_all(&data) {
                        Ok(()) => {}
                        Err(error) => {
                            eprintln!("Failed to write into stream: {}", error);
                            continue;
                        }
                    },
                    _ => {
                        eprintln!("failed to encode error response");
                        continue;
                    }
                };
                continue;
            }
        };
        println!("Chunk index request : {index}");
        let chunk = get_chunk(&file, &manifest, index);
        match chunk {
            Ok(chunk) => {
                let payload = encode_response(&Response::Success(chunk));
                match payload {
                    Ok(data) => match stream.write_all(&data) {
                        Ok(()) => {}
                        Err(error) => {
                            eprintln!("Failed to write into stream: {}", error);
                            continue;
                        }
                    },
                    _ => {
                        let payload = encode_response(&Response::Err(2));
                        match payload {
                            Ok(data) => {
                                if let Err(error) = stream.write_all(&data) {
                                    eprintln!("Failed to send error response: {}", error);
                                }
                            }
                            _ => {
                                eprintln!("failed to encode error response");
                                continue;
                            }
                        };
                    }
                }
            }
            _ => {
                let payload = encode_response(&Response::Err(2));
                match payload {
                    Ok(data) => match stream.write_all(&data) {
                        Ok(()) => {}
                        Err(error) => {
                            eprintln!("Failed to write into stream: {}", error);
                            continue;
                        }
                    },
                    _ => {
                        eprintln!("failed to encode error response");
                        continue;
                    }
                };
            }
        }
    }
    println!("Chunk sent successfully. Disconnecting from client");
    Ok(())
}
