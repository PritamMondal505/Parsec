use crate::manifest::Manifest;

#[derive(Debug, PartialEq, Eq)]
pub enum ChunkError {
    InvalidIndex,
    CorruptedFile,
}


pub fn get_chunk(
    file: &[u8],
    manifest: &Manifest,
    index: u32
)->Result<Vec<u8>,ChunkError>{
    if (file.len() as u64)!= manifest.file_size{
        return Err(ChunkError::CorruptedFile);
    }

    if index>=manifest.chunk_count{
        return Err(ChunkError::InvalidIndex);
    }

    let i = u64::from(index) * u64::from(manifest.chunk_size);
    let mut arr:Vec<u8>=Vec::new();
    for j in i..(i+manifest.chunk_size as u64).min(manifest.file_size){
        arr.push(file[j as usize]);

    }
    return Ok(arr);
}