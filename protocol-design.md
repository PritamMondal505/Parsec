# Protocol Design

## Request Format

A request consists of a 4-byte unsigned integer representing the requested chunk index. The integer is encoded in big-endian byte order.

## Response Format

A response consists of:
- 1-byte status code.
- 4-byte unsigned integer representing the payload length, encoded in big-endian byte order.
- The chunk data, whose size is specified by the length field.

Status codes:
- `0`: Success.
- `1`: Invalid chunk index.
- `2`: Internal server error.

Error responses have a payload length of zero and contain no chunk data.

## Validation

The server validates the requested index against the manifest's chunk count. The manifest's `chunk_len()` method determines the expected size of a valid chunk, including the potentially shorter final chunk.

The client validates the response status and declared payload length against the expected chunk length. Payload lengths exceeding the maximum chunk size are rejected.

## Message Completion

TCP is a byte stream and does not preserve message boundaries. The receiver reads the fixed-size response header first, then reads exactly the number of payload bytes specified by the length field. If the connection closes before the full header or payload is received, the response is treated as truncated.

## Payload & Peer Selection

- **Opaque bytes**: Chunk payloads are transferred as raw bytes (`&[u8]`), so any binary or text file is supported without encoding assumptions.
- **Sequential round-robin**: The joining client fetches chunks `0..chunk_count` sequentially in order, rotating through the configured peer list (`peers[i % peers.len()]`).