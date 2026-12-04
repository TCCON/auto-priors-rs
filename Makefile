cargo-build:
	cargo build --release

sqlx-offline:
	cargo sqlx prepare --workspace -- --all-targets

test:
	SQLX_OFFLINE=true cargo test --features=container-tests -- --test-threads=1 $(TEST)

test-with-most:
	SQLX_OFFLINE=true cargo test --features=container-tests,ginput-tests,network-tests -- --test-threads=1 $(TEST)

test-with-all:
	SQLX_OFFLINE=true cargo test --features=container-tests,ginput-tests,network-tests,slow-tests -- --test-threads=1 $(TEST)
