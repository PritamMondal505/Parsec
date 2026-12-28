use parsec::client::{ClientError, fetch_chunk, fetch_chunk_with_failover, fetch_file};
use parsec::manifest::Manifest;
use parsec::protocol::{Response, decode_request, encode_response};
use parsec::server::run_server;
use parsec::verify::VerifyError;
use sha2::{Digest, Sha256};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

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

#[tokio::test]
async fn test_fetch_chunk_success() {
    let manifest = create_manifest();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();

    let server_task = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();

        let mut request = [0u8; 4];
        stream.read_exact(&mut request).await.unwrap();

        let index = decode_request(&request, 3).unwrap();
        assert_eq!(index, 1);

        let response = encode_response(&Response::Success(b"EFGH".to_vec())).unwrap();
        stream.write_all(&response).await.unwrap();
    });

    let result = fetch_chunk(&address.to_string(), 1, &manifest).await;

    assert_eq!(result.unwrap(), b"EFGH".to_vec());

    server_task.await.unwrap();
}

#[tokio::test]
async fn test_fetch_chunk_truncated_response() {
    let manifest = create_manifest();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();

    let server_task = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();

        let mut request = [0u8; 4];
        stream.read_exact(&mut request).await.unwrap();

        // Status 0, payload length 4
        let header = [0u8, 0, 0, 0, 4];
        stream.write_all(&header).await.unwrap();

        // Send only 2 bytes, then close the connection.
        stream.write_all(b"EF").await.unwrap();
    });

    let result = fetch_chunk(&address.to_string(), 1, &manifest).await;

    assert!(matches!(result, Err(ClientError::PayloadReadFailed(_))));

    server_task.await.unwrap();
}

#[tokio::test]
async fn test_fetch_chunk_peer_closes_early() {
    let manifest = create_manifest();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();

    let server_task = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();

        // Close the connection without sending a response.
        drop(stream);
    });

    let result = fetch_chunk(&address.to_string(), 1, &manifest).await;

    assert!(matches!(result, Err(ClientError::HeaderReadFailed(_))));

    server_task.await.unwrap();
}

#[tokio::test]
async fn test_fetch_chunk_corrupted_data() {
    let manifest = create_manifest();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();

    let server_task = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();

        let mut request = [0u8; 4];
        stream.read_exact(&mut request).await.unwrap();

        // Send corrupted bytes of the expected length (4 bytes, but wrong content).
        let response = encode_response(&Response::Success(b"XXXX".to_vec())).unwrap();
        stream.write_all(&response).await.unwrap();
    });

    let result = fetch_chunk(&address.to_string(), 1, &manifest).await;

    assert!(matches!(
        result,
        Err(ClientError::VerificationFailed(VerifyError::HashMismatch))
    ));

    server_task.await.unwrap();
}

#[tokio::test]
async fn test_fetch_chunk_hang_timeout() {
    let manifest = create_manifest();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();

    let _server_task = tokio::spawn(async move {
        let (_stream, _) = listener.accept().await.unwrap();
        // Hold the connection open and never send a response.
        tokio::time::sleep(tokio::time::Duration::from_secs(60)).await;
    });

    let result = fetch_chunk(&address.to_string(), 1, &manifest).await;

    assert!(matches!(result, Err(ClientError::TimeOut)));
}

#[tokio::test]
async fn test_retry_success() {
    let manifest = create_manifest();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();

    let server_task = tokio::spawn(async move {
        // First attempt: close immediately without responding.
        let (stream, _) = listener.accept().await.unwrap();
        drop(stream);

        // Second attempt: respond with valid chunk 1.
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut request = [0u8; 4];
        stream.read_exact(&mut request).await.unwrap();
        let response = encode_response(&Response::Success(b"EFGH".to_vec())).unwrap();
        stream.write_all(&response).await.unwrap();
    });

    let peers = vec![address];
    let result = fetch_chunk_with_failover(&peers, 1, &manifest, 5, 1).await;

    assert_eq!(result.unwrap(), b"EFGH".to_vec());
    server_task.await.unwrap();
}

#[tokio::test]
async fn test_failover_success() {
    let manifest = create_manifest();

    let bad_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let bad_addr = bad_listener.local_addr().unwrap().to_string();

    let good_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let good_addr = good_listener.local_addr().unwrap().to_string();

    let bad_task = tokio::spawn(async move {
        for _ in 0..=1 {
            let (mut stream, _) = bad_listener.accept().await.unwrap();
            let mut request = [0u8; 4];
            let _ = stream.read_exact(&mut request).await;
            let response = encode_response(&Response::Success(b"XXXX".to_vec())).unwrap();
            let _ = stream.write_all(&response).await;
        }
    });

    let good_task = tokio::spawn(async move {
        let (mut stream, _) = good_listener.accept().await.unwrap();
        let mut request = [0u8; 4];
        stream.read_exact(&mut request).await.unwrap();
        let response = encode_response(&Response::Success(b"EFGH".to_vec())).unwrap();
        stream.write_all(&response).await.unwrap();
    });

    let peers = vec![bad_addr, good_addr];
    let result = fetch_chunk_with_failover(&peers, 1, &manifest, 5, 1).await;

    assert_eq!(result.unwrap(), b"EFGH".to_vec());
    bad_task.await.unwrap();
    good_task.await.unwrap();
}

#[tokio::test]
async fn test_all_peers_fail() {
    let manifest = create_manifest();

    let l1 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr1 = l1.local_addr().unwrap().to_string();

    let l2 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr2 = l2.local_addr().unwrap().to_string();

    let t1 = tokio::spawn(async move {
        for _ in 0..=1 {
            if let Ok((stream, _)) = l1.accept().await {
                drop(stream);
            }
        }
    });

    let t2 = tokio::spawn(async move {
        for _ in 0..=1 {
            if let Ok((stream, _)) = l2.accept().await {
                drop(stream);
            }
        }
    });

    let peers = vec![addr1, addr2];
    let result = fetch_chunk_with_failover(&peers, 1, &manifest, 5, 1).await;

    assert!(result.is_err());
    t1.await.unwrap();
    t2.await.unwrap();
}

#[tokio::test]
async fn test_fetch_file_concurrent_success() {
    let data = b"ABCDEFGHIJ".to_vec();
    let manifest = create_manifest();

    let l1 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr1 = l1.local_addr().unwrap().to_string();
    let l2 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr2 = l2.local_addr().unwrap().to_string();

    let d1 = data.clone();
    let m1 = manifest.clone();
    tokio::spawn(async move {
        let _ = run_server(l1, d1, m1).await;
    });

    let d2 = data.clone();
    let m2 = manifest.clone();
    tokio::spawn(async move {
        let _ = run_server(l2, d2, m2).await;
    });

    let out_path = std::env::temp_dir().join("parsec_test_concurrent_success.txt");
    let out_str = out_path.to_str().unwrap();

    fetch_file(&[addr1, addr2], &manifest, out_str)
        .await
        .unwrap();

    let downloaded = std::fs::read(&out_path).unwrap();
    assert_eq!(downloaded, data);
    let _ = std::fs::remove_file(&out_path);
}

#[tokio::test]
async fn test_reassembly_out_of_order_arrival() {
    let data = b"ABCDEFGHIJ".to_vec();
    let manifest = create_manifest();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let server_data = data.clone();
    let server_manifest = manifest.clone();

    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let d = server_data.clone();
            let m = server_manifest.clone();
            tokio::spawn(async move {
                let mut req = [0u8; 4];
                if stream.read_exact(&mut req).await.is_ok()
                    && let Ok(idx) = decode_request(&req, m.chunk_count)
                {
                    // Delay earlier chunks more so chunks arrive out of order (2, then 1, then 0).
                    let delay_ms = match idx {
                        0 => 120,
                        1 => 40,
                        _ => 0,
                    };
                    if delay_ms > 0 {
                        tokio::time::sleep(tokio::time::Duration::from_millis(delay_ms)).await;
                    }
                    let start = (idx * m.chunk_size) as usize;
                    let end = (start + m.chunk_size as usize).min(d.len());
                    let resp = encode_response(&Response::Success(d[start..end].to_vec())).unwrap();
                    let _ = stream.write_all(&resp).await;
                }
            });
        }
    });

    let out_path = std::env::temp_dir().join("parsec_test_out_of_order.txt");
    let out_str = out_path.to_str().unwrap();

    fetch_file(&[addr], &manifest, out_str).await.unwrap();

    let downloaded = std::fs::read(&out_path).unwrap();
    assert_eq!(downloaded, data);
    let _ = std::fs::remove_file(&out_path);
}

#[tokio::test]
async fn test_reassembly_out_of_order_arrival() {
    let data = b"ABCDEFGHIJ".to_vec();
    let manifest = create_manifest();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let server_data = data.clone();
    let server_manifest = manifest.clone();

    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let d = server_data.clone();
            let m = server_manifest.clone();
            tokio::spawn(async move {
                let mut req = [0u8; 4];
                if stream.read_exact(&mut req).await.is_ok()
                    && let Ok(idx) = decode_request(&req, m.chunk_count)
                {
                    // Delay earlier chunks more so chunks arrive out of order (2, then 1, then 0).
                    let delay_ms = match idx {
                        0 => 120,
                        1 => 40,
                        _ => 0,
                    };
                    if delay_ms > 0 {
                        tokio::time::sleep(tokio::time::Duration::from_millis(delay_ms)).await;
                    }
                    let start = (idx * m.chunk_size) as usize;
                    let end = (start + m.chunk_size as usize).min(d.len());
                    let resp = encode_response(&Response::Success(d[start..end].to_vec())).unwrap();
                    let _ = stream.write_all(&resp).await;
                }
            });
        }
    });

    let out_path = std::env::temp_dir().join("parsec_test_out_of_order.txt");
    let out_str = out_path.to_str().unwrap();

    fetch_file(&[addr], &manifest, out_str).await.unwrap();

    let downloaded = std::fs::read(&out_path).unwrap();
    assert_eq!(downloaded, data);
    let _ = std::fs::remove_file(&out_path);
}

#[tokio::test]
async fn test_reassembly_missing_chunk() {
    let data = b"ABCDEFGHIJ".to_vec();
    let manifest = create_manifest();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let server_data = data.clone();
    let server_manifest = manifest.clone();

    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let d = server_data.clone();
            let m = server_manifest.clone();
            tokio::spawn(async move {
                let mut req = [0u8; 4];
                if stream.read_exact(&mut req).await.is_ok()
                    && let Ok(idx) = decode_request(&req, m.chunk_count)
                {
                    if idx == 2 {
                        // Simulate missing chunk 2 by closing without responding.
                        return;
                    }
                    let start = (idx * m.chunk_size) as usize;
                    let end = (start + m.chunk_size as usize).min(d.len());
                    let resp = encode_response(&Response::Success(d[start..end].to_vec())).unwrap();
                    let _ = stream.write_all(&resp).await;
                }
            });
        }
    });

    let out_path = std::env::temp_dir().join("parsec_test_missing_chunk.txt");
    let _ = std::fs::remove_file(&out_path);
    let out_str = out_path.to_str().unwrap();

    let result = fetch_file(&[addr], &manifest, out_str).await;
    assert!(result.is_err());
    assert!(!out_path.exists());
}

#[tokio::test]
async fn test_reassembly_whole_file_hash_mismatch() {
    let data = b"ABCDEFGHIJ".to_vec();
    let mut manifest = create_manifest();
    manifest.file_hash = [0xFFu8; 32]; // Corrupt whole-file hash while chunk hashes remain valid.

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let d = data.clone();
    let m = manifest.clone();
    tokio::spawn(async move {
        let _ = run_server(listener, d, m).await;
    });

    let out_path = std::env::temp_dir().join("parsec_test_file_hash_mismatch.txt");
    let out_str = out_path.to_str().unwrap();

    let result = fetch_file(&[addr], &manifest, out_str).await;
    assert!(matches!(
        result,
        Err(ClientError::VerificationFailed(VerifyError::HashMismatch))
    ));
    let _ = std::fs::remove_file(&out_path);
}

#[tokio::test]
async fn test_reassembly_missing_chunk() {
    let data = b"ABCDEFGHIJ".to_vec();
    let manifest = create_manifest();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let server_data = data.clone();
    let server_manifest = manifest.clone();

    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let d = server_data.clone();
            let m = server_manifest.clone();
            tokio::spawn(async move {
                let mut req = [0u8; 4];
                if stream.read_exact(&mut req).await.is_ok()
                    && let Ok(idx) = decode_request(&req, m.chunk_count)
                {
                    if idx == 2 {
                        // Simulate missing chunk 2 by closing without responding.
                        return;
                    }
                    let start = (idx * m.chunk_size) as usize;
                    let end = (start + m.chunk_size as usize).min(d.len());
                    let resp = encode_response(&Response::Success(d[start..end].to_vec())).unwrap();
                    let _ = stream.write_all(&resp).await;
                }
            });
        }
    });

    let out_path = std::env::temp_dir().join("parsec_test_missing_chunk.txt");
    let _ = std::fs::remove_file(&out_path);
    let out_str = out_path.to_str().unwrap();

    let result = fetch_file(&[addr], &manifest, out_str).await;
    assert!(result.is_err());
    assert!(!out_path.exists());
}

#[tokio::test]
async fn test_reassembly_whole_file_hash_mismatch() {
    let data = b"ABCDEFGHIJ".to_vec();
    let mut manifest = create_manifest();
    manifest.file_hash = [0xFFu8; 32]; // Corrupt whole-file hash while chunk hashes remain valid.

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let d = data.clone();
    let m = manifest.clone();
    tokio::spawn(async move {
        let _ = run_server(listener, d, m).await;
    });

    let out_path = std::env::temp_dir().join("parsec_test_file_hash_mismatch.txt");
    let out_str = out_path.to_str().unwrap();

    let result = fetch_file(&[addr], &manifest, out_str).await;
    assert!(matches!(
        result,
        Err(ClientError::VerificationFailed(VerifyError::HashMismatch))
    ));
    let _ = std::fs::remove_file(&out_path);
}

#[tokio::test]
async fn test_fetch_file_with_always_failing_peer() {
    let data = b"ABCDEFGHIJ".to_vec();
    let manifest = create_manifest();

    let bad_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let bad_addr = bad_listener.local_addr().unwrap().to_string();
    tokio::spawn(async move {
        while let Ok((stream, _)) = bad_listener.accept().await {
            drop(stream);
        }
    });

    let good_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let good_addr = good_listener.local_addr().unwrap().to_string();
    let d = data.clone();
    let m = manifest.clone();
    tokio::spawn(async move {
        let _ = run_server(good_listener, d, m).await;
    });

    let out_path = std::env::temp_dir().join("parsec_test_failing_peer.txt");
    let out_str = out_path.to_str().unwrap();

    fetch_file(&[bad_addr, good_addr], &manifest, out_str)
        .await
        .unwrap();

    let downloaded = std::fs::read(&out_path).unwrap();
    assert_eq!(downloaded, data);
    let _ = std::fs::remove_file(&out_path);
}

#[tokio::test]
async fn test_reassembly_out_of_order_arrival() {
    let data = b"ABCDEFGHIJ".to_vec();
    let manifest = create_manifest();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let server_data = data.clone();
    let server_manifest = manifest.clone();

    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let d = server_data.clone();
            let m = server_manifest.clone();
            tokio::spawn(async move {
                let mut req = [0u8; 4];
                if stream.read_exact(&mut req).await.is_ok()
                    && let Ok(idx) = decode_request(&req, m.chunk_count)
                {
                    // Delay earlier chunks more so chunks arrive out of order (2, then 1, then 0).
                    let delay_ms = match idx {
                        0 => 120,
                        1 => 40,
                        _ => 0,
                    };
                    if delay_ms > 0 {
                        tokio::time::sleep(tokio::time::Duration::from_millis(delay_ms)).await;
                    }
                    let start = (idx * m.chunk_size) as usize;
                    let end = (start + m.chunk_size as usize).min(d.len());
                    let resp = encode_response(&Response::Success(d[start..end].to_vec())).unwrap();
                    let _ = stream.write_all(&resp).await;
                }
            });
        }
    });

    let out_path = std::env::temp_dir().join("parsec_test_out_of_order.txt");
    let out_str = out_path.to_str().unwrap();

    fetch_file(&[addr], &manifest, out_str).await.unwrap();

    let downloaded = std::fs::read(&out_path).unwrap();
    assert_eq!(downloaded, data);
    let _ = std::fs::remove_file(&out_path);
}

#[tokio::test]
async fn test_reassembly_missing_chunk() {
    let data = b"ABCDEFGHIJ".to_vec();
    let manifest = create_manifest();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let server_data = data.clone();
    let server_manifest = manifest.clone();

    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let d = server_data.clone();
            let m = server_manifest.clone();
            tokio::spawn(async move {
                let mut req = [0u8; 4];
                if stream.read_exact(&mut req).await.is_ok()
                    && let Ok(idx) = decode_request(&req, m.chunk_count)
                {
                    if idx == 2 {
                        // Simulate missing chunk 2 by closing without responding.
                        return;
                    }
                    let start = (idx * m.chunk_size) as usize;
                    let end = (start + m.chunk_size as usize).min(d.len());
                    let resp = encode_response(&Response::Success(d[start..end].to_vec())).unwrap();
                    let _ = stream.write_all(&resp).await;
                }
            });
        }
    });

    let out_path = std::env::temp_dir().join("parsec_test_missing_chunk.txt");
    let _ = std::fs::remove_file(&out_path);
    let out_str = out_path.to_str().unwrap();

    let result = fetch_file(&[addr], &manifest, out_str).await;
    assert!(result.is_err());
    assert!(!out_path.exists());
}

#[tokio::test]
async fn test_reassembly_whole_file_hash_mismatch() {
    let data = b"ABCDEFGHIJ".to_vec();
    let mut manifest = create_manifest();
    manifest.file_hash = [0xFFu8; 32]; // Corrupt whole-file hash while chunk hashes remain valid.

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let d = data.clone();
    let m = manifest.clone();
    tokio::spawn(async move {
        let _ = run_server(listener, d, m).await;
    });

    let out_path = std::env::temp_dir().join("parsec_test_file_hash_mismatch.txt");
    let out_str = out_path.to_str().unwrap();

    let result = fetch_file(&[addr], &manifest, out_str).await;
    assert!(matches!(
        result,
        Err(ClientError::VerificationFailed(VerifyError::HashMismatch))
    ));
    let _ = std::fs::remove_file(&out_path);
}

#[tokio::test]
async fn test_fetch_file_with_slow_peer() {
    let data = b"ABCDEFGHIJ".to_vec();
    let manifest = create_manifest();

    let slow_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let slow_addr = slow_listener.local_addr().unwrap().to_string();
    let slow_data = data.clone();
    let slow_manifest = manifest.clone();
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = slow_listener.accept().await {
            let d = slow_data.clone();
            let m = slow_manifest.clone();
            tokio::spawn(async move {
                let mut req = [0u8; 4];
                if stream.read_exact(&mut req).await.is_ok()
                    && let Ok(idx) = decode_request(&req, m.chunk_count)
                {
                    tokio::time::sleep(tokio::time::Duration::from_millis(150)).await;
                    let start = (idx * m.chunk_size) as usize;
                    let end = (start + m.chunk_size as usize).min(d.len());
                    let resp = encode_response(&Response::Success(d[start..end].to_vec())).unwrap();
                    let _ = stream.write_all(&resp).await;
                }
            });
        }
    });

    let fast_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let fast_addr = fast_listener.local_addr().unwrap().to_string();
    let d = data.clone();
    let m = manifest.clone();
    tokio::spawn(async move {
        let _ = run_server(fast_listener, d, m).await;
    });

    let out_path = std::env::temp_dir().join("parsec_test_slow_peer.txt");
    let out_str = out_path.to_str().unwrap();

    fetch_file(&[slow_addr, fast_addr], &manifest, out_str)
        .await
        .unwrap();

    let downloaded = std::fs::read(&out_path).unwrap();
    assert_eq!(downloaded, data);
    let _ = std::fs::remove_file(&out_path);
}

#[tokio::test]
async fn test_reassembly_out_of_order_arrival() {
    let data = b"ABCDEFGHIJ".to_vec();
    let manifest = create_manifest();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let server_data = data.clone();
    let server_manifest = manifest.clone();

    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let d = server_data.clone();
            let m = server_manifest.clone();
            tokio::spawn(async move {
                let mut req = [0u8; 4];
                if stream.read_exact(&mut req).await.is_ok()
                    && let Ok(idx) = decode_request(&req, m.chunk_count)
                {
                    // Delay earlier chunks more so chunks arrive out of order (2, then 1, then 0).
                    let delay_ms = match idx {
                        0 => 120,
                        1 => 40,
                        _ => 0,
                    };
                    if delay_ms > 0 {
                        tokio::time::sleep(tokio::time::Duration::from_millis(delay_ms)).await;
                    }
                    let start = (idx * m.chunk_size) as usize;
                    let end = (start + m.chunk_size as usize).min(d.len());
                    let resp = encode_response(&Response::Success(d[start..end].to_vec())).unwrap();
                    let _ = stream.write_all(&resp).await;
                }
            });
        }
    });

    let out_path = std::env::temp_dir().join("parsec_test_out_of_order.txt");
    let out_str = out_path.to_str().unwrap();

    fetch_file(&[addr], &manifest, out_str).await.unwrap();

    let downloaded = std::fs::read(&out_path).unwrap();
    assert_eq!(downloaded, data);
    let _ = std::fs::remove_file(&out_path);
}

#[tokio::test]
async fn test_reassembly_missing_chunk() {
    let data = b"ABCDEFGHIJ".to_vec();
    let manifest = create_manifest();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let server_data = data.clone();
    let server_manifest = manifest.clone();

    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let d = server_data.clone();
            let m = server_manifest.clone();
            tokio::spawn(async move {
                let mut req = [0u8; 4];
                if stream.read_exact(&mut req).await.is_ok()
                    && let Ok(idx) = decode_request(&req, m.chunk_count)
                {
                    if idx == 2 {
                        // Simulate missing chunk 2 by closing without responding.
                        return;
                    }
                    let start = (idx * m.chunk_size) as usize;
                    let end = (start + m.chunk_size as usize).min(d.len());
                    let resp = encode_response(&Response::Success(d[start..end].to_vec())).unwrap();
                    let _ = stream.write_all(&resp).await;
                }
            });
        }
    });

    let out_path = std::env::temp_dir().join("parsec_test_missing_chunk.txt");
    let _ = std::fs::remove_file(&out_path);
    let out_str = out_path.to_str().unwrap();

    let result = fetch_file(&[addr], &manifest, out_str).await;
    assert!(result.is_err());
    assert!(!out_path.exists());
}

#[tokio::test]
async fn test_reassembly_whole_file_hash_mismatch() {
    let data = b"ABCDEFGHIJ".to_vec();
    let mut manifest = create_manifest();
    manifest.file_hash = [0xFFu8; 32]; // Corrupt whole-file hash while chunk hashes remain valid.

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let d = data.clone();
    let m = manifest.clone();
    tokio::spawn(async move {
        let _ = run_server(listener, d, m).await;
    });

    let out_path = std::env::temp_dir().join("parsec_test_file_hash_mismatch.txt");
    let out_str = out_path.to_str().unwrap();

    let result = fetch_file(&[addr], &manifest, out_str).await;
    assert!(matches!(
        result,
        Err(ClientError::VerificationFailed(VerifyError::HashMismatch))
    ));
    let _ = std::fs::remove_file(&out_path);
}
