use crate::manifest::Manifest;
use crate::protocol;
use crate::protocol::encode_request;
use std::io::Read;
use std::io::Write;
use std::net::TcpStream;

#[derive(Debug)]
pub enum ClientError {
    ConnectionFailed(std::io::Error),
    RequestFailed(std::io::Error),
    HeaderReadFailed(std::io::Error),
    PayloadReadFailed(std::io::Error),
    InvalidChunkLength,
    Protocol(protocol::ProtocolError),
    ServerError(u8),
}


pub fn fetch_chunk(address: &str, index: u32, manifest:&Manifest) -> Result<Vec<u8>, ClientError> {
    let mut stream = match TcpStream::connect(address) {
        Ok(stream) => stream,
        Err(error) => return Err(ClientError::ConnectionFailed(error)),
    };
    let chunk_index: u32 = index;
    let request = encode_request(chunk_index);
    let expected_chunk_length;
    if index==manifest.chunk_count-1{
        expected_chunk_length=(manifest.file_size-(index as u64*manifest.chunk_size as u64)) as u32;
    }
    else {
        expected_chunk_length=manifest.chunk_size;
    }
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
    _ => return Err(ClientError::Protocol(protocol::ProtocolError::InvalidStatus)),
}
    let chunk_length: u32 =
        u32::from_be_bytes([response[1], response[2], response[3], response[4]]);
    if chunk_length!=expected_chunk_length {
        return Err(ClientError::InvalidChunkLength);
    }
    let mut chunk=vec![0; chunk_length as usize];
    match stream.read_exact(&mut chunk){
        Ok(())=>{},
        Err(error)=> return Err(ClientError::PayloadReadFailed(error))
    };

    Ok(chunk)
}
