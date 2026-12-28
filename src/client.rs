use crate::manifest::Manifest;
use crate::protocol;
use crate::protocol::encode_request;
use crate::verify;
use crate::verify::VerifyError;
use tokio::fs::File;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::task::JoinHandle;
use std::vec;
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

const IO_TIMEOUT: Duration = Duration::from_secs(5);

pub async fn fetch_chunk(address: &str, index: u32, manifest: &Manifest) -> Result<Vec<u8>, ClientError> {
    let mut stream = match timeout(IO_TIMEOUT, TcpStream::connect(address)).await {
        Ok(Ok(stream)) => stream,
        Ok(Err(error)) => return Err(ClientError::ConnectionFailed(error)),
        Err(_) => return Err(ClientError::TimeOut),
    };
    let chunk_index: u32 = index;
    let request = encode_request(chunk_index);

    let expected_chunk_length = if index == manifest.chunk_count - 1 {
        (manifest.file_size - (index as u64 * manifest.chunk_size as u64)) as u32
    } else {
        manifest.chunk_size
    };
    match stream.write_all(&request).await {
        Ok(_) => {}
        Err(error) => return Err(ClientError::RequestFailed(error)),
    };
    let mut response = [0u8; 5];
    match timeout(IO_TIMEOUT, stream.read_exact(&mut response)).await {
        Ok(Ok(_)) => {}
        Ok(Err(error)) => return Err(ClientError::HeaderReadFailed(error)),
        Err(_) => return Err(ClientError::TimeOut),
    };
    match response[0] {
        0 => {}
        1 | 2 => return Err(ClientError::ServerError(response[0])),
        _ => {
            return Err(ClientError::Protocol(
                protocol::ProtocolError::InvalidStatus,
            ));
        }
    }
    let chunk_length: u32 =
        u32::from_be_bytes([response[1], response[2], response[3], response[4]]);
    if chunk_length != expected_chunk_length {
        return Err(ClientError::InvalidChunkLength);
    }
    let mut chunk = vec![0; chunk_length as usize];
    match timeout(IO_TIMEOUT, stream.read_exact(&mut chunk)).await {
        Ok(Ok(_)) => {}
        Ok(Err(error)) => return Err(ClientError::PayloadReadFailed(error)),
        Err(_) => return Err(ClientError::TimeOut),
    };
    match verify::verify_chunk(index, &chunk, manifest).await {
        Ok(()) => {}
        Err(error) => return Err(ClientError::VerificationFailed(error)),
    }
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

pub async fn fetch_chunk_with_failover(peers: &[String], index: u32, manifest: &Manifest, dur:u64, max_retry:u32) -> Result<Vec<u8>, ClientError> {
    if peers.len()==0
    {return Err(ClientError::NoPeers);
    }
    for cur_peer in 0..peers.len(){
        for _retry in 0..max_retry+1 {
            let address=&peers[(index as usize+cur_peer) %peers.len()];
            match timeout(Duration::from_secs(dur), fetch_chunk(&address, index, manifest)).await {
                Ok(chunk)=> match chunk{
                    Ok(chunk)=> return Ok(chunk),
                    Err(err)=> {
                        if is_retryable(&err){
                            continue;
                        }else{
                            return Err(err);
                        }
                    }
                }
                _=> {continue;}
            }
        }
    }
    Err(ClientError::TimeOut)
}


pub async fn fetch_file(
    peers: &[String],
    manifest: &Manifest,
    output_path: &str,
) -> Result<(), ClientError> {
    if peers.is_empty() {
        return Err(ClientError::NoPeers);
    }
    let max_concurrency=5;
    let semaphore = Arc::new(Semaphore::new(max_concurrency as usize));
    let peers = Arc::new(peers.to_vec());
    let manifest = Arc::new(manifest.clone()); 
    let dur:u64 =5;
    let chunk_count = manifest.chunk_count;
    let mut arr: Vec<u8> = Vec::new();
    let mut handles: Vec<JoinHandle<Result<Vec<u8>, ClientError>>> = Vec::new();
    let max_retry=5;
    for chunk_index in 0..chunk_count {
        let semaphore2=Arc::clone(&semaphore);
        let peers = Arc::clone(&peers);
        let manifest = Arc::clone(&manifest);
        let handle = tokio::spawn(async move {
            let _permit=match semaphore2.acquire_owned().await {
            Ok(permit)=> permit,
            Err(_)=>return Err(ClientError::ConcurrencyError)
        };
        fetch_chunk_with_failover(
        &peers,
        chunk_index,
        &manifest,
        dur,
        max_retry,
        ).await
        });
        handles.push(handle);
    }

    let mut count=0;
    for handle in handles {
        count+=1;
    let chunk = match handle.await{
        Ok(Ok(chunk))=>chunk,
        Ok(Err(err))=>return Err(err),
        _=> return Err(ClientError::ChunkFetchError(count))
    };
    arr.extend(chunk);
    }

   
    match verify::verify_hash(&arr, &manifest.file_hash).await {
        Ok(_) => {}
        Err(error) => return Err(ClientError::VerificationFailed(error)),
    }

    let mut output = match File::create(output_path).await {
        Ok(file) => file,
        Err(error) => return Err(ClientError::FileCreateFailed(error)),
    };

    match output.write_all(&arr).await {
        Ok(_) => {}
        Err(error) => return Err(ClientError::FileWriteFailed(error)),
    };
    Ok(())
}
