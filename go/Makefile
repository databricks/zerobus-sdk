# Makefile for zerobus-sdk-go

FFI_FEATURES := eos,pat-auth
# Personal access token auth (Private Preview) compiles only with this Go build
# tag. An archive built with FFI_FEATURES links with and without it.
PAT_TAG := zerobus_pat

.PHONY: help build build-rust build-go clean fmt fmt-go fmt-rust lint lint-go lint-rust check test test-go test-go-pat test-rust examples release

help:
	@echo "Available targets:"
	@echo "  make build          - Build both Rust FFI and Go SDK"
	@echo "  make build-rust     - Build only the Rust FFI layer"
	@echo "  make build-go       - Build Rust FFI, then the Go SDK"
	@echo "  make clean          - Remove build artifacts"
	@echo "  make fmt            - Format all code (Go and Rust)"
	@echo "  make fmt-go         - Format Go code"
	@echo "  make fmt-rust       - Format Rust code"
	@echo "  make lint           - Run linters on all code"
	@echo "  make lint-go        - Run Go linters"
	@echo "  make lint-rust      - Run Rust linters"
	@echo "  make check          - Run all checks (fmt and lint)"
	@echo "  make test           - Run all tests (Rust and Go)"
	@echo "  make test-rust      - Run Rust unit tests"
	@echo "  make test-go        - Run Go unit tests"
	@echo "  make test-go-pat    - Run Go unit tests with the $(PAT_TAG) build tag"
	@echo "  make examples       - Build all examples"
	@echo "  make release        - Build release package"

build: build-rust build-go

build-rust:
	@echo "Building Rust FFI layer..."
	@ZEROBUS_BUILD_RUST=1
	@# Detect OS and Arch for the target directory
	@OS=$$(uname -s | tr '[:upper:]' '[:lower:]'); \
	ARCH=$$(uname -m); \
	case "$$OS" in \
		darwin*)  GOOS="darwin" ;; \
		linux*)   GOOS="linux" ;; \
		msys*|mingw*|cygwin*) GOOS="windows" ;; \
		*)        GOOS="$$OS" ;; \
	esac; \
	case "$$ARCH" in \
		x86_64)   GOARCH="amd64" ;; \
		aarch64|arm64)  GOARCH="arm64" ;; \
		*)        GOARCH="$$ARCH" ;; \
	esac; \
	LIB_DIR="lib/$${GOOS}_$${GOARCH}"; \
	echo "Target directory: $$LIB_DIR"; \
	mkdir -p $$LIB_DIR; \
	if [ "$$OS" = "Windows_NT" ] || [[ "$$OS" == *"mingw"* ]] || [[ "$$OS" == *"msys"* ]]; then \
		echo "Detected Windows - building for x86_64-pc-windows-gnu target"; \
		cd ../rust/ffi && cargo build --release --features $(FFI_FEATURES) --target x86_64-pc-windows-gnu || exit $$?; \
		cd -; \
		if [ -f ../rust/target/x86_64-pc-windows-gnu/release/libzerobus_ffi.a ]; then \
			cp ../rust/target/x86_64-pc-windows-gnu/release/libzerobus_ffi.a $$LIB_DIR/; \
		elif [ -f ../rust/target/release/zerobus_ffi.lib ]; then \
			cp ../rust/target/release/zerobus_ffi.lib $$LIB_DIR/libzerobus_ffi.a; \
		fi; \
	else \
		cd ../rust/ffi && cargo build --release --features $(FFI_FEATURES) || exit $$?; \
		cd -; \
		cp ../rust/target/release/libzerobus_ffi.a $$LIB_DIR/; \
	fi
	@echo "✓ Rust FFI layer built successfully"

build-go: build-rust
	@echo "Building Go SDK..."
	go build -v
	go build -v -tags $(PAT_TAG)
	@echo "✓ Go SDK built successfully"

clean:
	@echo "Cleaning build artifacts..."
	cd ../rust/ffi && cargo clean
	rm -rf lib/
	rm -f libzerobus_ffi.a
	rm -rf releases
	@echo "✓ Clean complete"

fmt: fmt-go fmt-rust

fmt-go:
	@echo "Formatting Go code..."
	go fmt ./...
	cd examples/json/single && go fmt ./...
	cd examples/json/federated && go fmt ./...
	cd examples/json/batch && go fmt ./...
	cd examples/json/ack_callback && go fmt ./...
	cd examples/json/persistent && go fmt ./...
	@# go fmt finds no package when every file needs a build tag.
	cd examples/json/pat && gofmt -l -w .
	cd examples/proto/single && go fmt ./...
	cd examples/proto/batch && go fmt ./...
	cd examples/arrow && go fmt ./...

fmt-rust:
	@echo "Formatting Rust code..."
	cd ../rust/ffi && cargo fmt --all

lint: lint-go lint-rust

lint-go:
	@echo "Linting Go code..."
	go vet ./...
	go vet -tags $(PAT_TAG) ./...
	cd examples/json/single && go vet ./...
	cd examples/json/federated && go vet ./...
	cd examples/json/batch && go vet ./...
	cd examples/json/ack_callback && go vet ./...
	cd examples/json/persistent && go vet ./...
	cd examples/json/pat && go vet -tags $(PAT_TAG) ./...
	cd examples/proto/single && go vet ./...
	cd examples/proto/batch && go vet ./...
	cd examples/arrow && go vet ./...

lint-rust:
	@echo "Linting Rust code..."
	cd ../rust/ffi && cargo clippy --all --features $(FFI_FEATURES) -- -D warnings

check: fmt lint

test: test-rust test-go test-go-pat

# CI prebuilds with TEST_ARGS=--no-run so linker retries never rerun tests.
test-rust:
	@echo "Running Rust tests..."
	cd ../rust/ffi && cargo test $(TEST_ARGS) --features $(FFI_FEATURES) -- --test-threads=1

test-go:
	@echo "Running Go unit tests..."
	go test -v -timeout 60s ./...
	cd tests && go test -v -timeout 60s ./...
	@echo "✓ All Go tests passed"

# Needs an FFI archive built with pat-auth (make build-rust or go generate).
test-go-pat:
	@echo "Running Go unit tests with the $(PAT_TAG) build tag..."
	go test -v -timeout 60s -tags $(PAT_TAG) ./...
	cd tests && go test -v -timeout 60s -tags $(PAT_TAG) ./...
	@echo "✓ All Go tests with the $(PAT_TAG) build tag passed"

examples: build
	@echo "Building examples..."
	cd examples/json/single && go build -o json-single main.go
	cd examples/json/federated && go build -o json-federated main.go
	cd examples/json/batch && go build -o json-batch main.go
	cd examples/json/ack_callback && go build -o json-ack-callback main.go
	cd examples/json/persistent && go build -o json-persistent main.go
	cd examples/json/pat && go build -tags $(PAT_TAG) -o json-pat main.go
	cd examples/proto/single && go build -o proto-single main.go
	cd examples/proto/batch && go build -o proto-batch main.go
	cd examples/arrow && go build -o arrow main.go
	@echo "✓ Examples built successfully"

release:
	@echo "Building release package..."
	./scripts/build-release.sh
