#[derive(Debug, PartialEq, Eq)]
pub enum ProtocolError {
    Truncated,
    OversizedLength,
    InvalidStatus,
    InvalidIndex,
    InvalidLength,
    InternalError,
}

pub fn encode_request(index: u32) -> [u8; 4] {
    index.to_be_bytes()
}

pub fn decode_request(bytes: &[u8], chunk_count: u32) -> Result<u32, ProtocolError> {
    if bytes.len() < 4 {
        return Err(ProtocolError::Truncated);
    }

    let arr: [u8; 4] = match bytes.try_into() {
        Ok(arr) => arr,
        Err(_) => return Err(ProtocolError::InvalidLength),
    };
    let index: u32 = u32::from_be_bytes(arr);
    if index >= chunk_count {
        return Err(ProtocolError::InvalidIndex);
    }
    Ok(index)
}

#[derive(Debug, PartialEq, Eq)]
pub enum Response {
    Success(Vec<u8>),
    Err(u8),
}

pub fn encode_response(response: &Response) -> Result<Vec<u8>, ProtocolError> {
    match response {
        Response::Success(data) => {
            let mut res = Vec::new();
            res.push(0);
            res.extend((data.len() as u32).to_be_bytes());
            res.extend(data);
            Ok(res)
        }
        Response::Err(1) => {
            let mut res = Vec::new();
            res.extend([1, 0, 0, 0, 0]);
            Ok(res)
        }
        Response::Err(2) => {
            let mut res = Vec::new();
            res.extend([2, 0, 0, 0, 0]);
            Ok(res)
        }
        Response::Err(_) => Err(ProtocolError::InternalError),
    }
}

pub fn decode_response(bytes: &[u8]) -> Result<Response, ProtocolError> {
    if bytes.len() < 5 {
        return Err(ProtocolError::Truncated);
    }

    let status = bytes[0];
    match status {
        0 => {
            let arr = bytes[1..5]
                .try_into()
                .map_err(|_| ProtocolError::InvalidLength)?;
            let len = u32::from_be_bytes(arr);
            if bytes.len() < 5 + len as usize {
                return Err(ProtocolError::Truncated);
            }
            let data = bytes[5..5 + len as usize].to_vec();
            Ok(Response::Success(data))
        }
        1 => Ok(Response::Err(1)),
        2 => Ok(Response::Err(2)),
        _ => Err(ProtocolError::InvalidStatus),
    }
}
