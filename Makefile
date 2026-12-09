.PHONY: check run-peer run-joiner

check:
	cargo fmt --check
	cargo clippy --all-targets -- -D warnings
	cargo test

run-peer: check
	cargo run --bin peer -- $(ARGS)

run-joiner: check
	cargo run --bin joiner -- $(ARGS)
