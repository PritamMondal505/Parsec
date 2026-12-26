use sha2::{Digest, Sha256};

use crate::{ manifest::Manifest};

#[derive(Debug, PartialEq, Eq)]
pub enum VerifyError{
    HashMismatch,
    InvalidIndex
}

pub fn verify_hash(data: &[u8],expected: &[u8;32])-> Result<(),VerifyError>{
    let actual: [u8;32]=Sha256::digest(data).into();
    if actual == *expected
    {
        Ok(())
    }else{
        Err(VerifyError::HashMismatch)
    }
}

pub fn verify_chunk(index:u32,chunk : &[u8], manifest : &Manifest)->Result<(),VerifyError>
{
    if index>=manifest.chunk_count {
        return Err(VerifyError::InvalidIndex)
    }
    let expected=manifest.chunk_hashes[index as usize];
    verify_hash(&chunk, &expected)
}

#[cfg(test)]
mod tests {
    use super::*;
    use sha2::{Digest, Sha256};

    #[test]
    fn test_verify_hash_match() {
        let data = b"hello world";
        let expected: [u8; 32] = Sha256::digest(data).into();
        assert_eq!(verify_hash(data, &expected), Ok(()));
    }

    #[test]
    fn test_verify_hash_mismatch() {
        let data = b"hello world";
        let wrong = b"hello";
        let expected: [u8; 32] = Sha256::digest(wrong).into();
        assert_eq!(verify_hash(data, &expected), Err(VerifyError::HashMismatch));
    }
}