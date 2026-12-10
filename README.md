# Parsec

A synchronous, blocking chunk-based file transfer system written in Rust using only the standard library for networking and I/O.

A file is split into `M` chunks according to a manifest, and `N` peers each serve the full file. A joining client (`joiner`) sequentially fetches each chunk in order, rotating through the peers in round-robin fashion, and reassembles the original file.

## Architecture

- **`src/manifest.rs`**: Parses and validates `manifest.txt` (`chunk_size`, `chunk_count`, `file_size`).
- **`src/protocol.rs`**: Binary framing for chunk requests and responses (see [protocol-design.md](protocol-design.md)).
- **`src/chunk.rs`**: Slices a file into indexed chunks, including a shorter final chunk when `file_size` is not a multiple of `chunk_size`.
- **`src/server.rs` / `src/bin/peer.rs`**: Blocking TCP server that serves requested chunks.
- **`src/client.rs` / `src/bin/joiner.rs`**: Blocking TCP client that fetches all chunks sequentially and writes the reassembled output file.

## Usage

### Local

Start one or more peers on different ports:

```bash
cargo run --bin peer -- 8001 original.txt manifest.txt
cargo run --bin peer -- 8002 original.txt manifest.txt
```

Run the joiner to download and reassemble the file:

```bash
cargo run --bin joiner -- manifest.txt downloaded.txt 127.0.0.1:8001 127.0.0.1:8002
```

### Docker

The included `Dockerfile` and `compose.yaml` run 4 peer containers (`peer1`–`peer4`) and 1 `joiner` container:

```bash
docker compose up --build --abort-on-container-exit
```

The reassembled file is written to `output/downloaded.txt`. Verify it matches `original.txt`:

```bash
cmp -s original.txt output/downloaded.txt && echo "Match!"
```

## Quality Gate

Run formatting, linting, and all unit/integration tests:

```bash
cargo fmt --check && cargo clippy -- -D warnings && cargo test
```
