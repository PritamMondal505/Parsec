
use parsec::protocol::{decode_request, encode_request, ProtocolError};

#[test]
fn test_encode_request() {
    assert_eq!(encode_request(5), [0, 0, 0, 5]);
}

#[test]
fn test_decode_request() {
    assert_eq!(decode_request(&[0, 0, 0, 5], 10), Ok(5));
}

#[test]
fn test_truncated_request() {
    assert_eq!(
        decode_request(&[0, 0, 5], 10),
        Err(ProtocolError::Truncated)
    );
}

#[test]
fn test_oversized_request() {
    assert_eq!(
        decode_request(&[0, 0, 0, 5, 1], 10),
        Err(ProtocolError::InvalidLength)
    );
}

#[test]
fn test_invalid_index() {
    assert_eq!(
        decode_request(&[0, 0, 0, 10], 10),
        Err(ProtocolError::InvalidIndex)
    );
}
