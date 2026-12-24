# Makefile for zerobus-sdk-dotnet

.PHONY: help build build-rust build-dotnet clean fmt fmt-dotnet fmt-rust lint lint-dotnet lint-rust check test test-dotnet test-rust examples release

FFI_FEATURES := pat-auth,avro

help:
	@echo "Available targets:"
	@echo "  make build          - Build both Rust FFI and .NET SDK"
	@echo "  make build-rust     - Build only the Rust FFI layer"
	@echo "  make build-dotnet   - Build only the .NET SDK"
	@echo "  make clean          - Remove build artifacts"
	@echo "  make fmt            - Format all code (Rust and .NET)"
	@echo "  make fmt-dotnet     - Format .NET code"
	@echo "  make fmt-rust       - Format Rust code"
	@echo "  make lint           - Run linters on all code"
	@echo "  make lint-dotnet    - Run .NET linters"
	@echo "  make lint-rust      - Run Rust linters"
	@echo "  make check          - Run all checks (fmt and lint)"
	@echo "  make test           - Run all tests (Rust and .NET)"
	@echo "  make test-rust      - Run Rust unit tests"
	@echo "  make test-dotnet    - Run .NET unit tests"
	@echo "  make examples       - Build all examples"

build: build-rust build-dotnet

# Invoke via `bash` explicitly: on Windows, make resolves a bare `./build_native.sh`
# through a shell where `bash` is the WSL launcher (no distro installed) and fails.
build-rust:
	bash ./build_native.sh
build-rust-force:
	bash ./build_native.sh --force

build-dotnet: build-rust
	@echo "Building .NET SDK..."
	dotnet build -p:SkipNativeBuild=true
	@echo "✓ .NET SDK built successfully"

clean:
	@echo "Cleaning build artifacts..."
	cd ../rust/ffi && cargo clean
	rm -rf src/Zerobus/runtimes/*
	rm -f libzerobus_ffi.a
	rm -rf releases
	@echo "✓ Clean complete"

fmt: fmt-dotnet fmt-rust

fmt-dotnet:
	@echo "Formatting .NET code..."
	dotnet format 

fmt-rust:
	@echo "Formatting Rust code..."
	cd ../rust/ffi && cargo fmt --all

lint: lint-dotnet lint-rust

lint-dotnet:
	@echo "Linting .NET code..."
	@echo ".NET linting not available as standalone yet - skipping lint-dotnet"

lint-rust:
	@echo "Linting Rust code..."
	cd ../rust/ffi && cargo clippy --all --features $(FFI_FEATURES) -- -D warnings

check: fmt lint

test: test-rust test-dotnet

# CI prebuilds with TEST_ARGS=--no-run so linker retries never rerun tests.
test-rust:
	@echo "Running Rust tests..."
	cd ../rust/ffi && cargo test $(TEST_ARGS) --features $(FFI_FEATURES) -- --test-threads=1

test-dotnet: build-rust
	@echo "Running .NET unit tests..."
	dotnet test -p:SkipNativeBuild=true
	@echo "✓ All .NET tests passed"

examples: build
	@echo "Building examples..."
	dotnet build examples/ArrowBatch -p:SkipNativeBuild=true
	dotnet build examples/JsonSingle -p:SkipNativeBuild=true
	dotnet build examples/JsonBatch -p:SkipNativeBuild=true
	dotnet build examples/JsonAckCallback -p:SkipNativeBuild=true
	dotnet build examples/ProtoDynamic -p:SkipNativeBuild=true
	dotnet build examples/ProtoSingle -p:SkipNativeBuild=true
	dotnet build examples/JsonPat -p:SkipNativeBuild=true
	dotnet build examples/JsonFederated -p:SkipNativeBuild=true
	dotnet build examples/JsonHeadersProvider -p:SkipNativeBuild=true
	dotnet build examples/AvroBatch -p:SkipNativeBuild=true
	dotnet build examples/JsonMultiplexed -p:SkipNativeBuild=true
	@echo "✓ Examples built successfully"
