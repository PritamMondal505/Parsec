FROM rust:1.85-slim AS builder

WORKDIR /app
COPY Cargo.toml Cargo.lock* ./
COPY src ./src

RUN cargo build --release --bins

FROM debian:bookworm-slim

COPY --from=builder /app/target/release/peer /usr/local/bin/peer
COPY --from=builder /app/target/release/joiner /usr/local/bin/joiner

WORKDIR /data
