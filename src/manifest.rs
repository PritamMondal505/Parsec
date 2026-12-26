const MAX_CHUNK_SIZE: u64 = 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Manifest {
    pub chunk_size: u32,
    pub chunk_count: u32,
    pub file_size: u64,
    pub file_hash: [u8; 32],
    pub chunk_hashes: Vec<[u8; 32]>,
}

#[derive(Debug, PartialEq, Eq)]
pub enum ManifestError {
    MissingField(&'static str),
    Malformed,
    InvalidHex,
    ZeroValue(&'static str),
    Inconsistent, // too large, or the numbers don't agree
}

impl Manifest {
    pub fn parse(text: &str) -> Result<Self, ManifestError> {
        let mut size = None;
        let mut count = None;
        let mut file = None;
        let mut file_hash = None;
        let mut chunk_hashes = Vec::new();

        for line in text.lines() {
            let line = line.trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }

            let (key, value) = match line.split_once('=') {
                Some(pair) => pair,
                None => return Err(ManifestError::Malformed),
            };
            let key = key.trim();
            let value = value.trim();

            match key {
                "chunk_size" | "chunk_count" | "file_size" => {
                    let number: u64 = value.parse().map_err(|_| ManifestError::Malformed)?;
                    if key == "chunk_size" {
                        size = Some(number);
                    } else if key == "chunk_count" {
                        count = Some(number);
                    } else {
                        file = Some(number);
                    }
                }
                "file_hash" => {
                    file_hash = Some(parse_hex_hash(value)?);
                }
                "chunk_hash" => {
                    chunk_hashes.push(parse_hex_hash(value)?);
                }
                _ => continue,
            }
        }

        let size = required(size, "chunk_size")?;
        let count = required(count, "chunk_count")?;
        let file_size = required(file, "file_size")?;
        let file_hash = file_hash.ok_or(ManifestError::MissingField("file_hash"))?;

        if size > MAX_CHUNK_SIZE || count > u64::from(u32::MAX) {
            return Err(ManifestError::Inconsistent);
        }

        let mut expected_count = file_size / size;
        if file_size % size != 0 {
            expected_count += 1; // the shorter last chunk
        }
        if count != expected_count || chunk_hashes.len() != count as usize {
            return Err(ManifestError::Inconsistent);
        }

        Ok(Manifest {
            chunk_size: size as u32,
            chunk_count: count as u32,
            file_size,
            file_hash,
            chunk_hashes,
        })
    }

    /// Returns None if the index is out of range.
    pub fn chunk_len(&self, i: u32) -> Option<u64> {
        if i >= self.chunk_count {
            return None;
        }
        let chunk_size = u64::from(self.chunk_size);
        let remaining = self.file_size - u64::from(i) * chunk_size;
        if remaining < chunk_size {
            Some(remaining)
        } else {
            Some(chunk_size)
        }
    }
}

fn parse_hex_hash(value: &str) -> Result<[u8; 32], ManifestError> {
    let mut hash = [0u8; 32];
    hex::decode_to_slice(value, &mut hash).map_err(|_| ManifestError::InvalidHex)?;
    Ok(hash)
}

fn required(value: Option<u64>, name: &'static str) -> Result<u64, ManifestError> {
    match value {
        None => Err(ManifestError::MissingField(name)),
        Some(0) => Err(ManifestError::ZeroValue(name)),
        Some(n) => Ok(n),
    }
}
