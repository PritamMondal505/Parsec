use crate::manifest::Manifest;
use crate::protocol;
use crate::protocol::encode_request;
use crate::verify;
use crate::verify::VerifyError;
use std::fs::File;
use std::io::Read;
use std::io::Write;
use std::net::TcpStream;
use std::vec;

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
    ServerError(u8),
}

pub fn fetch_chunk(address: &str, index: u32, manifest: &Manifest) -> Result<Vec<u8>, ClientError> {
    let mut stream = match TcpStream::connect(address) {
        Ok(stream) => stream,
        Err(error) => return Err(ClientError::ConnectionFailed(error)),
    };
    let chunk_index: u32 = index;
    let request = encode_request(chunk_index);

    let expected_chunk_length = if index == manifest.chunk_count - 1 {
        (manifest.file_size - (index as u64 * manifest.chunk_size as u64)) as u32
    } else {
        manifest.chunk_size
    };
    match stream.write_all(&request) {
        Ok(()) => {}
        Err(error) => return Err(ClientError::RequestFailed(error)),
    };
    let mut response = [0u8; 5];
    match stream.read_exact(&mut response) {
        Ok(()) => {}
        Err(error) => return Err(ClientError::HeaderReadFailed(error)),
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
    match stream.read_exact(&mut chunk) {
        Ok(()) => {}
        Err(error) => return Err(ClientError::PayloadReadFailed(error)),
    };
    match verify::verify_chunk(index, &chunk, manifest) {
        Ok(()) => {}
        Err(error) => return Err(ClientError::VerificationFailed(error)),
    }
    Ok(chunk)
}

pub fn fetch_file(
    peers: &[String],
    manifest: &Manifest,
    output_path: &str,
) -> Result<(), ClientError> {
    if peers.is_empty() {
        return Err(ClientError::NoPeers);
    }
    let chunk_count = manifest.chunk_count;
    let mut arr: Vec<u8> = Vec::new();
    for chunk_index in 0..chunk_count {
        let chunk = fetch_chunk(
            &peers[chunk_index as usize % peers.len()],
            chunk_index,
            manifest,
        )?;
        arr.extend(chunk);
    }

    let mut output = match File::create(output_path) {
        Ok(file) => file,
        Err(error) => return Err(ClientError::FileCreateFailed(error)),
    };

    match verify::verify_hash(&arr, &manifest.file_hash) {
        Ok(_) => {}
        Err(error) => return Err(ClientError::VerificationFailed(error)),
    }

    match output.write_all(&arr) {
        Ok(()) => {}
        Err(error) => return Err(ClientError::FileWriteFailed(error)),
    };
    Ok(())
}
