check:
	cargo fmt --check
	cargo clippy --all-targets --all-features -- -D warnings
	cargo test --all-features
	RUSTDOCFLAGS="-D warnings" cargo doc --no-deps --all-features

bench:
	cargo bench --bench unix
	cargo bench --bench udp

.PHONY: check bench
