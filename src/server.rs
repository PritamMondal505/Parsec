use crate::chunk::get_chunk;
use crate::manifest::Manifest;
use crate::protocol::{ProtocolError, Response, decode_request, encode_response};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use std::sync::Arc;

pub async fn run_server(listener: TcpListener, file: Vec<u8>, manifest: Manifest) -> std::io::Result<()> {
    let file = Arc::new(file);
    let manifest = Arc::new(manifest);
    loop {
        let mut stream=match listener.accept().await {
            Ok((stream,_))=>stream,
            Err(error)=>{
                eprintln!("Failed to connect to client: {}",error);
                continue;
            }
        };
        println!("Client connected");
        let file = Arc::clone(&file);
        let manifest = Arc::clone(&manifest);
        // handle request
        tokio::spawn(async move {
            let mut buffer = [0u8; 4];
        match stream.read_exact(&mut buffer).await {
            Ok(_) => {}
            Err(error) => {
                eprintln!("Failed to read from stream: {}", error);
                return ();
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
                    Ok(data) => match stream.write_all(&data).await {
                        Ok(_) => {}
                        Err(error) => {
                            eprintln!("Failed to write into stream: {}", error);
                            return ();
                        }
                    },
                    _ => {
                        eprintln!("failed to encode error response");
                        return ();
                    }
                };
                return ();
            }
        };
        println!("Chunk index request : {index}");
        let chunk = get_chunk(&file, &manifest, index); 
        match chunk {
            Ok(chunk) => {
                let payload = encode_response(&Response::Success(chunk));
                match payload {
                    Ok(data) => match stream.write_all(&data).await {
                        Ok(_) => {}
                        Err(error) => {
                            eprintln!("Failed to write into stream: {}", error);
                            return ();
                        }
                    },
                    _ => {
                        let payload = encode_response(&Response::Err(2));
                        match payload {
                            Ok(data) => {
                                if let Err(error) = stream.write_all(&data).await {
                                    eprintln!("Failed to send error response: {}", error);
                                }
                            }
                            _ => {
                                eprintln!("failed to encode error response");
                                return ();
                            }
                        };
                    }
                }
            }
            _ => {
                let payload = encode_response(&Response::Err(2));
                match payload {
                    Ok(data) => match stream.write_all(&data).await {
                        Ok(_) => {}
                        Err(error) => {
                            eprintln!("Failed to write into stream: {}", error);
                            return ();
                        }
                    },
                    _ => {
                        eprintln!("failed to encode error response");
                        return ();
                    }
                };
            }
        }
        });
        
    }
}


