# Makefile for zerobus-sdk-rs

.PHONY: help build build-release clean fmt lint check test build-jni build-jni-test build-ffi

help:
	@echo "Available targets:"
	@echo "  make build          - Build the project for debugging"
	@echo "  make build-release  - Build the project for release"
	@echo "  make build-jni      - Build JNI library for Java SDK"
	@echo "  make build-ffi      - Build C FFI library for language bindings"
	@echo "  make clean          - Remove build artifacts"
	@echo "  make fmt            - Format code with rustfmt"
	@echo "  make lint           - Run linting with clippy"
	@echo "  make check          - Run all checks (fmt and lint)"
	@echo "  make test           - Run tests for all workspace packages"

build:
	cargo build --workspace

build-release:
	cargo build --release --workspace

build-jni:
	cargo build --release -p zerobus-jni --features avro

build-jni-test:
	cargo build --release -p zerobus-jni --features test-helpers,avro

build-ffi:
	cargo build --release -p zerobus-ffi

clean:
	cargo clean

fmt:
	cargo fmt --all

# Enabling the SDK's optional features on the whole workspace would compile
# them into FFI too, so the SDK and JNI are checked in their own commands.
# The `tests` crate turns on the FFI's `pat-auth` for test targets, so the
# workspace command checks the FFI with it and the FFI's own command checks the
# default build.
# The default build is linted only: testing it as well adds a build
# configuration that the CI test runner has no disk space for.
lint:
	cargo clippy --workspace --exclude databricks-zerobus-ingest-sdk --exclude zerobus-jni --all-targets -- -D warnings
	cargo clippy -p tests --features internal-grpc-channel --test grpc_channel_factory -- -D warnings
	# test-support with default features (Arrow-free): the workspace run above unifies arrow-flight on.
	cargo clippy -p zerobus-test-support --all-targets -- -D warnings
	cargo clippy -p zerobus-ffi --all-targets -- -D warnings
	cargo clippy -p databricks-zerobus-ingest-sdk --all-features --all-targets -- -D warnings
	cargo clippy -p databricks-zerobus-ingest-sdk --no-default-features --all-targets -- -D warnings
	cargo clippy -p databricks-zerobus-ingest-sdk --no-default-features --features eos --all-targets -- -D warnings
	cargo clippy -p databricks-zerobus-ingest-sdk --no-default-features --features pat-auth --all-targets -- -D warnings
	cargo clippy -p databricks-zerobus-ingest-sdk --no-default-features --features internal-grpc-channel --all-targets -- -D warnings
	cargo clippy -p zerobus-jni --all-features --all-targets -- -D warnings

check: fmt lint

# CI prebuilds with TEST_ARGS=--no-run so linker retries never rerun tests.
test:
	cargo test $(TEST_ARGS) --workspace --exclude databricks-zerobus-ingest-sdk --exclude zerobus-jni
	cargo test $(TEST_ARGS) -p tests --features internal-grpc-channel --test grpc_channel_factory
	cargo test $(TEST_ARGS) -p databricks-zerobus-ingest-sdk --all-features
	cargo test $(TEST_ARGS) -p databricks-zerobus-ingest-sdk --no-default-features
# The missing-auth wording is pinned per feature set; all-features and no-features above skip
# `testing` alone (how the C FFI builds the SDK) and `pat-auth` alone (a Rust user's build).
	cargo test $(TEST_ARGS) -p databricks-zerobus-ingest-sdk --features testing --lib missing_auth
	cargo test $(TEST_ARGS) -p databricks-zerobus-ingest-sdk --features pat-auth --lib missing_auth
	cargo test $(TEST_ARGS) -p zerobus-jni --all-features
