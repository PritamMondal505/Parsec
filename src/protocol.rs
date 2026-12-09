#[derive(Debug, PartialEq, Eq)]
pub enum ProtocolError {
    Truncated,
    OversizedLength,
    InvalidStatus,
    InvalidIndex,
    InvalidLength,
}

pub fn encode_request(index:u32)->[u8;4]{
    return index.to_be_bytes();
}

pub fn decode_request(bytes:&[u8],chunk_count:u32)->Result<u32,ProtocolError>{

    if bytes.len()<4{
        return Err(ProtocolError::Truncated);
    }

    let arr: [u8; 4] = match bytes.try_into() {
    Ok(arr) => arr,
    Err(_) => return Err(ProtocolError::InvalidLength),
};
    let index:u32=u32::from_be_bytes(arr);
    if(index>=chunk_count)
    {
        return Err(ProtocolError::InvalidIndex);
    }
    Ok(index)
}   

