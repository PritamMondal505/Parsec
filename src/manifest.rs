const MAX_CHUNK_SIZE: u64 = 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Manifest {
    pub chunk_size: u32,
    pub chunk_count: u32,
    pub file_size: u64,
}

#[derive(Debug, PartialEq, Eq)]
pub enum ManifestError {
    MissingField(&'static str),
    Malformed,
    ZeroValue(&'static str),
    Inconsistent, // too large, or the numbers don't agree
}

impl Manifest {
    pub fn parse(text: &str) -> Result<Self, ManifestError> {
        let mut size = None;
        let mut count = None;
        let mut file = None;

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

            // ignore other keys, such as hash fields
            if key != "chunk_size" && key != "chunk_count" && key != "file_size" {
                continue;
            }

            let number: u64 = match value.trim().parse() {
                Ok(n) => n,
                Err(_) => return Err(ManifestError::Malformed),
            };

            if key == "chunk_size" {
                size = Some(number);
            } else if key == "chunk_count" {
                count = Some(number);
            } else {
                file = Some(number);
            }
        }

        let size = match required(size, "chunk_size") {
            Ok(n) => n,
            Err(e) => return Err(e),
        };
        let count = match required(count, "chunk_count") {
            Ok(n) => n,
            Err(e) => return Err(e),
        };
        let file_size = match required(file, "file_size") {
            Ok(n) => n,
            Err(e) => return Err(e),
        };

        if size > MAX_CHUNK_SIZE || count > u64::from(u32::MAX) {
            return Err(ManifestError::Inconsistent);
        }

        let mut expected_count = file_size / size;
        if file_size % size != 0 {
            expected_count += 1; // the shorter last chunk
        }
        if count != expected_count {
            return Err(ManifestError::Inconsistent);
        }

        Ok(Manifest {
            chunk_size: size as u32,
            chunk_count: count as u32,
            file_size,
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

fn required(value: Option<u64>, name: &'static str) -> Result<u64, ManifestError> {
    match value {
        None => Err(ManifestError::MissingField(name)),
        Some(0) => Err(ManifestError::ZeroValue(name)),
        Some(n) => Ok(n),
    }
}