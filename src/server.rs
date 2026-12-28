
use crate::chunk::get_chunk;
use crate::manifest::Manifest;
use crate::protocol::{ProtocolError, Response, decode_request, encode_response};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use std::sync::Arc;

pub async fn run_server(listener: TcpListener, file: Vec<u8>, manifest: Manifest) -> std::io::Result<()> {
    let file = Arc::new(file);
    let manifest = Arc::new(manifest);

    tracing::info!("Peer server started");

    loop {
        let mut stream = match listener.accept().await {
            Ok((stream, address)) => {
                tracing::info!("Client connected: {}", address);
                stream
            }
            Err(error) => {
                tracing::error!("Failed to accept client connection: {}", error);
                continue;
            }
        };

        let file = Arc::clone(&file);
        let manifest = Arc::clone(&manifest);

        tokio::spawn(async move {
            let mut buffer = [0u8; 4];

            match stream.read_exact(&mut buffer).await {
                Ok(_) => {}
                Err(error) => {
                    tracing::warn!("Failed to read request from client: {}", error);
                    return;
                }
            }

            let chunk_index = decode_request(&buffer, manifest.chunk_count);

            let index: u32 = match chunk_index {
                Ok(index) => index,
                Err(error) => {
                    tracing::warn!("Invalid chunk request: {:?}", error);

                    let response = match error {
                        ProtocolError::InvalidIndex => Response::Err(1),
                        _ => Response::Err(2),
                    };

                    let payload = encode_response(&response);

                    match payload {
                        Ok(data) => {
                            if let Err(error) = stream.write_all(&data).await {
                                tracing::error!("Failed to send error response: {}", error);
                            }
                        }
                        Err(error) => {
                            tracing::error!("Failed to encode error response: {:?}", error);
                        }
                    };

                    return;
                }
            };

            tracing::debug!("Received request for chunk {}", index);

            let chunk = get_chunk(&file, &manifest, index);

            match chunk {
                Ok(chunk) => {
                    tracing::debug!("Successfully retrieved chunk {}", index);

                    let payload = encode_response(&Response::Success(chunk));

                    match payload {
                        Ok(data) => {
                            if let Err(error) = stream.write_all(&data).await {
                                tracing::error!("Failed to send chunk {}: {}", index, error);
                                return;
                            }

                            tracing::info!("Successfully served chunk {}", index);
                        }
                        Err(error) => {
                            tracing::error!("Failed to encode chunk {}: {:?}", index, error);

                            let payload = encode_response(&Response::Err(2));

                            match payload {
                                Ok(data) => {
                                    if let Err(error) = stream.write_all(&data).await {
                                        tracing::error!("Failed to send error response: {}", error);
                                    }
                                }
                                Err(error) => {
                                    tracing::error!("Failed to encode error response: {:?}", error);
                                }
                            };
                        }
                    }
                }
                Err(error) => {
                    tracing::error!("Failed to retrieve chunk {}: {:?}", index, error);

                    let payload = encode_response(&Response::Err(2));

                    match payload {
                        Ok(data) => {
                            if let Err(error) = stream.write_all(&data).await {
                                tracing::error!("Failed to write error response: {}", error);
                            }
                        }
                        Err(error) => {
                            tracing::error!("Failed to encode error response: {:?}", error);
                        }
                    };
                }
            }
        });
    }
}
