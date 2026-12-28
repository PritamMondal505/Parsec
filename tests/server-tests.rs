use parsec::client::fetch_chunk;
use parsec::manifest::Manifest;
use parsec::server::run_server;
use sha2::{Digest, Sha256};
use tokio::net::TcpListener;

#[tokio::test]
async fn test_server_concurrent_clients() {
    let data = b"ABCDEFGHIJ".to_vec();
    let manifest = Manifest {
        chunk_size: 4,
        chunk_count: 3,
        file_size: 10,
        file_hash: Sha256::digest(&data).into(),
        chunk_hashes: vec![
            Sha256::digest(b"ABCD").into(),
            Sha256::digest(b"EFGH").into(),
            Sha256::digest(b"IJ").into(),
        ],
    };

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();

    let server_manifest = manifest.clone();
    tokio::spawn(async move {
        let _ = run_server(listener, data, server_manifest).await;
    });

    let (r0, r1, r2) = tokio::join!(
        fetch_chunk(&addr, 0, &manifest),
        fetch_chunk(&addr, 1, &manifest),
        fetch_chunk(&addr, 2, &manifest),
    );

    assert_eq!(r0.unwrap(), b"ABCD".to_vec());
    assert_eq!(r1.unwrap(), b"EFGH".to_vec());
    assert_eq!(r2.unwrap(), b"IJ".to_vec());
}
