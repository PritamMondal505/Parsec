use parsec::client::{ClientError, fetch_chunk};
use parsec::manifest::Manifest;
use parsec::protocol::{Response, decode_request, encode_response};
use parsec::verify::VerifyError;
use sha2::{Digest, Sha256};
use std::io::{Read, Write};
use std::net::TcpListener;
use std::thread;

fn create_manifest() -> Manifest {
    Manifest {
        chunk_size: 4,
        chunk_count: 3,
        file_size: 10,
        file_hash: Sha256::digest(b"ABCDEFGHIJ").into(),
        chunk_hashes: vec![
            Sha256::digest(b"ABCD").into(),
            Sha256::digest(b"EFGH").into(),
            Sha256::digest(b"IJ").into(),
        ],
    }
}

#[test]
fn test_fetch_chunk_success() {
    let manifest = create_manifest();

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();

    let server_thread = thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();

        let mut request = [0u8; 4];
        stream.read_exact(&mut request).unwrap();

        let index = decode_request(&request, 3).unwrap();
        assert_eq!(index, 1);

        let response = encode_response(&Response::Success(b"EFGH".to_vec())).unwrap();
        stream.write_all(&response).unwrap();
    });

    let result = fetch_chunk(&address.to_string(), 1, &manifest);

    assert_eq!(result.unwrap(), b"EFGH".to_vec());

    server_thread.join().unwrap();
}

#[test]
fn test_fetch_chunk_truncated_response() {
    let manifest = create_manifest();

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();

    let server_thread = thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();

        let mut request = [0u8; 4];
        stream.read_exact(&mut request).unwrap();

        // Status 0, payload length 4
        let header = [0u8, 0, 0, 0, 4];
        stream.write_all(&header).unwrap();

        // Send only 2 bytes, then close the connection.
        stream.write_all(b"EF").unwrap();
    });

    let result = fetch_chunk(&address.to_string(), 1, &manifest);

    assert!(matches!(result, Err(ClientError::PayloadReadFailed(_))));

    server_thread.join().unwrap();
}

#[test]
fn test_fetch_chunk_peer_closes_early() {
    let manifest = create_manifest();

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();

    let server_thread = thread::spawn(move || {
        let (stream, _) = listener.accept().unwrap();

        // Close the connection without sending a response.
        drop(stream);
    });

    let result = fetch_chunk(&address.to_string(), 1, &manifest);

    assert!(matches!(result, Err(ClientError::HeaderReadFailed(_))));

    server_thread.join().unwrap();
}

#[test]
fn test_fetch_chunk_corrupted_data() {
    let manifest = create_manifest();

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();

    let server_thread = thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();

        let mut request = [0u8; 4];
        stream.read_exact(&mut request).unwrap();

        // Send corrupted bytes of the expected length (4 bytes, but wrong content).
        let response = encode_response(&Response::Success(b"XXXX".to_vec())).unwrap();
        stream.write_all(&response).unwrap();
    });

    let result = fetch_chunk(&address.to_string(), 1, &manifest);

    assert!(matches!(
        result,
        Err(ClientError::VerificationFailed(VerifyError::HashMismatch))
    ));

    server_thread.join().unwrap();
}
