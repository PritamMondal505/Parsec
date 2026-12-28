
use crate::manifest::Manifest;
use crate::protocol;
use crate::protocol::encode_request;
use crate::verify;
use crate::verify::VerifyError;
use tokio::fs::File;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::task::JoinHandle;
use tokio::time::{timeout, Duration};
use std::sync::Arc;
use tokio::sync::Semaphore;

#[derive(Debug)]
pub enum ClientError {
    ConnectionFailed(std::io::Error),
    RequestFailed(std::io::Error),
    HeaderReadFailed(std::io::Error),
    PayloadReadFailed(std::io::Error),
    InvalidChunkLength,
    Protocol(protocol::ProtocolError),
    FileCreateFailed(std::io::Error),
    FileWriteFailed(std::io::Error),
    VerificationFailed(VerifyError),
    NoPeers,
    TimeOut,
    ConcurrencyError,
    ChunkFetchError(u32),
    ServerError(u8),
}

pub async fn fetch_chunk(
    address: &str,
    index: u32,
    manifest: &Manifest,
) -> Result<Vec<u8>, ClientError> {
    if index >= manifest.chunk_count {
        return Err(ClientError::Protocol(
            protocol::ProtocolError::InvalidStatus,
        ));
    }

    tracing::debug!(
        peer = %address,
        chunk = index,
        "Starting chunk fetch"
    );

    let mut stream = match TcpStream::connect(address).await {
        Ok(stream) => stream,
        Err(error) => return Err(ClientError::ConnectionFailed(error)),
    };

    tracing::debug!(peer = %address, chunk = index, "Connected to peer");

    let request = encode_request(index);

    let expected_chunk_length = if index == manifest.chunk_count - 1 {
        (manifest.file_size - (index as u64 * manifest.chunk_size as u64)) as u32
    } else {
        manifest.chunk_size
    };

    if let Err(error) = stream.write_all(&request).await {
        return Err(ClientError::RequestFailed(error));
    }

    let mut response = [0u8; 5];

    if let Err(error) = stream.read_exact(&mut response).await {
        return Err(ClientError::HeaderReadFailed(error));
    }

    match response[0] {
        0 => {}
        1 | 2 => return Err(ClientError::ServerError(response[0])),
        _ => {
            return Err(ClientError::Protocol(
                protocol::ProtocolError::InvalidStatus,
            ));
        }
    }

    let chunk_length = u32::from_be_bytes([
        response[1],
        response[2],
        response[3],
        response[4],
    ]);

    if chunk_length != expected_chunk_length {
        tracing::warn!(
            peer = %address,
            chunk = index,
            expected = expected_chunk_length,
            received = chunk_length,
            "Invalid chunk length"
        );
        return Err(ClientError::InvalidChunkLength);
    }

    let mut chunk = vec![0; chunk_length as usize];

    if let Err(error) = stream.read_exact(&mut chunk).await {
        return Err(ClientError::PayloadReadFailed(error));
    }

    if let Err(error) = verify::verify_chunk(index, &chunk, manifest).await {
        tracing::warn!(
            peer = %address,
            chunk = index,
            error = ?error,
            "Chunk verification failed"
        );
        return Err(ClientError::VerificationFailed(error));
    }

    tracing::debug!(
        peer = %address,
        chunk = index,
        bytes = chunk.len(),
        "Chunk fetched and verified"
    );

    Ok(chunk)
}

pub fn is_retryable(err: &ClientError) -> bool {
    match err {
        ClientError::TimeOut
        | ClientError::ConnectionFailed(_)
        | ClientError::RequestFailed(_)
        | ClientError::HeaderReadFailed(_)
        | ClientError::PayloadReadFailed(_)
        | ClientError::VerificationFailed(_) => true,

        ClientError::ServerError(2) => true,

        ClientError::ServerError(1)
        | ClientError::NoPeers
        | ClientError::InvalidChunkLength
        | ClientError::Protocol(_)
        | ClientError::FileCreateFailed(_)
        | ClientError::ChunkFetchError(_)
        | ClientError::ConcurrencyError
        | ClientError::FileWriteFailed(_) => false,

        ClientError::ServerError(_) => false,
    }
}

pub async fn fetch_chunk_with_failover(
    peers: &[String],
    index: u32,
    manifest: &Manifest,
    dur: u64,
    max_retry: u32,
) -> Result<Vec<u8>, ClientError> {
    if peers.is_empty() {
        return Err(ClientError::NoPeers);
    }

    let mut last_error = ClientError::TimeOut;

    for cur_peer in 0..peers.len() {
        let address = &peers[(index as usize + cur_peer) % peers.len()];

        for retry in 0..=max_retry {
            tracing::debug!(
                chunk = index,
                peer = %address,
                attempt = retry + 1,
                "Attempting chunk fetch"
            );

            let result = timeout(
                Duration::from_secs(dur),
                fetch_chunk(address, index, manifest),
            )
            .await;

            let err = match result {
                Ok(Ok(chunk)) => {
                    tracing::info!(
                        chunk = index,
                        peer = %address,
                        bytes = chunk.len(),
                        attempt = retry + 1,
                        "Chunk successfully served by peer"
                    );
                    return Ok(chunk);
                }
                Ok(Err(error)) => error,
                Err(_) => ClientError::TimeOut,
            };

            if !is_retryable(&err) {
                tracing::error!(
                    chunk = index,
                    peer = %address,
                    error = ?err,
                    "Non-retryable chunk fetch error"
                );
                return Err(err);
            }

            tracing::warn!(
                chunk = index,
                peer = %address,
                attempt = retry + 1,
                error = ?err,
                "Chunk fetch failed; retrying"
            );

            last_error = err;
        }

        if cur_peer + 1 < peers.len() {
            let next_peer = &peers[(index as usize + cur_peer + 1) % peers.len()];

            tracing::warn!(
                chunk = index,
                failed_peer = %address,
                next_peer = %next_peer,
                "Exhausted retries; failing over to another peer"
            );
        }
    }

    tracing::error!(
        chunk = index,
        error = ?last_error,
        "Failed to fetch chunk from all peers"
    );

    Err(last_error)
}

#[derive(Debug, Clone)]
pub struct FetchConfig {
    pub max_concurrency: usize,
    pub max_retries: u32,
    pub timeout_secs: u64,
}

impl Default for FetchConfig {
    fn default() -> Self {
        Self {
            max_concurrency: 5,
            max_retries: 5,
            timeout_secs: 5,
        }
    }
}

pub async fn fetch_file(
    peers: &[String],
    manifest: &Manifest,
    output_path: &str,
) -> Result<(), ClientError> {
    fetch_file_with_config(
        peers,
        manifest,
        output_path,
        &FetchConfig::default(),
    )
    .await
}

pub async fn fetch_file_with_config(
    peers: &[String],
    manifest: &Manifest,
    output_path: &str,
    config: &FetchConfig,
) -> Result<(), ClientError> {
    if peers.is_empty() {
        return Err(ClientError::NoPeers);
    }

    let semaphore = Arc::new(Semaphore::new(config.max_concurrency.max(1)));
    let peers = Arc::new(peers.to_vec());
    let manifest = Arc::new(manifest.clone());
    let chunk_count = manifest.chunk_count;

    let mut arr: Vec<u8> = Vec::new();

    let mut handles: Vec<(
        u32,
        JoinHandle<Result<Vec<u8>, ClientError>>,
    )> = Vec::new();

    tracing::info!(
        chunk_count,
        peers = peers.len(),
        max_concurrency = config.max_concurrency,
        max_retries = config.max_retries,
        timeout_secs = config.timeout_secs,
        "Starting concurrent file fetch"
    );

    for chunk_index in 0..chunk_count {
        let semaphore2 = Arc::clone(&semaphore);
        let peers = Arc::clone(&peers);
        let manifest = Arc::clone(&manifest);
        let dur = config.timeout_secs;
        let max_retry = config.max_retries;

        let handle = tokio::spawn(async move {
            let _permit = match semaphore2.acquire_owned().await {
                Ok(permit) => permit,
                Err(_) => return Err(ClientError::ConcurrencyError),
            };

            fetch_chunk_with_failover(
                &peers,
                chunk_index,
                &manifest,
                dur,
                max_retry,
            )
            .await
        });

        handles.push((chunk_index, handle));
    }

    for (index, handle) in handles {
        let chunk = match handle.await {
            Ok(Ok(chunk)) => chunk,
            Ok(Err(error)) => {
                tracing::error!(
                    chunk = index,
                    error = ?error,
                    "Chunk download failed"
                );
                return Err(error);
            }
            Err(error) => {
                tracing::error!(
                    chunk = index,
                    error = %error,
                    "Chunk task failed"
                );
                return Err(ClientError::ChunkFetchError(index));
            }
        };

        tracing::debug!(
            chunk = index,
            bytes = chunk.len(),
            "Chunk collected"
        );

        arr.extend(chunk);
    }

    if let Err(error) = verify::verify_hash(&arr, &manifest.file_hash).await {
        tracing::error!(
            error = ?error,
            "Whole-file verification failed"
        );
        return Err(ClientError::VerificationFailed(error));
    }

    tracing::info!("Whole-file hash verified");

    let mut output = match File::create(output_path).await {
        Ok(file) => file,
        Err(error) => return Err(ClientError::FileCreateFailed(error)),
    };

    if let Err(error) = output.write_all(&arr).await {
        return Err(ClientError::FileWriteFailed(error));
    }

    tracing::info!(
        output = %output_path,
        bytes = arr.len(),
        "Output file written successfully"
    );

    Ok(())
}
