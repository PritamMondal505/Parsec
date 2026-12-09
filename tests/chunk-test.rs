
use parsec::chunk::{get_chunk, ChunkError};
use parsec::manifest::Manifest;

fn create_manifest() -> Manifest {
    Manifest {
        chunk_size: 4,
        chunk_count: 3,
        file_size: 10,
    }
}

#[test]
fn test_first_chunk() {
    let file = b"ABCDEFGHIJ";
    let manifest = create_manifest();

    assert_eq!(
        get_chunk(file, &manifest, 0),
        Ok(b"ABCD".to_vec())
    );
}

#[test]
fn test_middle_chunk() {
    let file = b"ABCDEFGHIJ";
    let manifest = create_manifest();

    assert_eq!(
        get_chunk(file, &manifest, 1),
        Ok(b"EFGH".to_vec())
    );
}

#[test]
fn test_last_chunk() {
    let file = b"ABCDEFGHIJ";
    let manifest = create_manifest();

    assert_eq!(
        get_chunk(file, &manifest, 2),
        Ok(b"IJ".to_vec())
    );
}

#[test]
fn test_invalid_index() {
    let file = b"ABCDEFGHIJ";
    let manifest = create_manifest();

    assert_eq!(
        get_chunk(file, &manifest, 3),
        Err(ChunkError::InvalidIndex)
    );
}

#[test]
fn test_corrupted_file() {
    let file = b"ABCDEFGH";
    let manifest = create_manifest();

    assert_eq!(
        get_chunk(file, &manifest, 0),
        Err(ChunkError::CorruptedFile)
    );
}

#[test]
fn test_file_smaller_than_chunk_size() {
    let file = b"ABC";
    let manifest = Manifest {
        chunk_size: 4,
        chunk_count: 1,
        file_size: 3,
    };

    assert_eq!(
        get_chunk(file, &manifest, 0),
        Ok(b"ABC".to_vec())
    );
}