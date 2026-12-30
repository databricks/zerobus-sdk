# Contributing to the Zerobus SDK for .NET

Please read the [top-level CONTRIBUTING.md](https://github.com/databricks/zerobus-sdk/blob/main/CONTRIBUTING.md) first for general contribution guidelines, pull request process, commit requirements, and DCO/sign-off requirements.

This document covers .NET-specific development setup and workflow.

## Development Setup

### Prerequisites

- Git
- .NET SDK 10.0 or higher (the projects target both .NET 8 and .NET 10)
- Rust toolchain (`cargo`) - [Install Rust](https://rustup.rs/)
- Bash shell (used by `build_native.sh`)

### Setting Up Your Development Environment

1. **Clone the repository:**
	```bash
	git clone https://github.com/databricks/zerobus-sdk.git
	cd zerobus-sdk/dotnet
	```

2. **Build the project:**
	```bash
	make build
	```

	This will:
	- Build the Rust FFI layer (`zerobus_ffi`)
	- Build the .NET SDK
	- Place the native library in `src/Zerobus/runtimes/<RID>/native/`

3. **Run tests:**
	```bash
	make test
	```

## Coding Style

Code style is enforced by formatters in pull requests. We use `dotnet format` and `rustfmt`.

### Running the Formatter

Format your code before committing:

```bash
make fmt
```

This runs:
- `dotnet format` for .NET code
- `cargo fmt --all` for Rust FFI code

### Running Linters

Check your code for issues:

```bash
make lint
```

This runs:
- Rust linting via `cargo clippy --all --features pat-auth,avro -- -D warnings`
- .NET lint target currently prints a message and does not run standalone analyzers

## Testing

Run the full test suite:

```bash
make test
```

This runs:
- Rust FFI tests via `cargo test --features pat-auth,avro`
- .NET tests via `dotnet test -p:SkipNativeBuild=true`

### Running Tests Individually

- Unit tests:
  ```bash
  dotnet test tests/Zerobus.Tests
  ```

- Integration tests:
  ```bash
  dotnet test tests/Zerobus.IntegrationTests
  ```

Most integration tests start a mock gRPC server (`MockServerFixture`). The Arrow tests in
`ArrowFlightMockIntegrationTests` start a mock Arrow Flight server (`FlightFixture`,
`MockFlightServer`). A few tests start no server. They exercise the SDK through the native FFI
layer.

### Proxy settings for local runs

The unit and integration tests connect to loopback addresses, and the core does not bypass the
proxy for them. The token request and schema fetch tests use a separate HTTP client, which does
not read `no_grpc_proxy`. If a proxy variable is set in your shell, unset it before you run the
tests. Or add `localhost,127.0.0.1` to `no_grpc_proxy`, `no_proxy` and `NO_PROXY`: the core
reads `no_grpc_proxy` first, and the HTTP client reads `no_proxy` and `NO_PROXY`.
`ProxyIntegrationTests` clears and sets these variables itself and restores them afterwards.

## Working with the Native FFI Layer

The .NET SDK relies on the Rust FFI library in `../rust/ffi`.

When making FFI-related changes:

1. Update Rust code in `../rust/ffi/src/`
2. Update exported C API in `../rust/ffi/zerobus.h` if needed
3. Update .NET interop bindings in `src/Zerobus/Native/`
4. Rebuild native artifacts:
	```bash
	./build_native.sh
	```
5. Run tests:
	```bash
	make test
	```

### Native Build Notes

- `dotnet build` automatically invokes `build_native.sh` from MSBuild.
- `build_native.sh`, the release workflow, and `make lint` / `make test` build the FFI
  with the `pat-auth` and `avro` features, which export the entry points that
  `src/Zerobus/Native/` binds. Include both in new .NET build paths.
- To skip automatic native build when a prebuilt library is already present, use the
  command below. PAT factories require `pat-auth` and Avro factories require `avro`.
  JSON and protobuf with OAuth or custom headers work without either.
  ```bash
  dotnet build -p:SkipNativeBuild=true
  ```
- The script invokes Cargo on every build so that Cargo can detect changes to any
  dependency and apply the correct features. `--force` remains a compatibility alias.
- The native build needs Rust 1.89 or newer: Avro requires 1.89, and the FFI's always-enabled
  Arrow Flight dependency requires 1.88.

## NuGet lock files

Direct package versions live in `Directory.Packages.props`. The full restore graph (including transitives) is pinned in `packages.lock.json` next to each project that restores NuGet packages (the SDK, tests, and the examples; the examples restore the SDK's dependencies, including Apache.Arrow and logging). CI restore runs in locked mode and fails if those files are stale.

After changing a version in `Directory.Packages.props`, regenerate the lock files:

```bash
dotnet restore
```

Commit the updated `packages.lock.json` files with the version change.

## Continuous Integration

All pull requests must pass CI checks.

The .NET checks run in `.github/workflows/ci-dotnet.yml`:

- **fmt** (Linux): runs `make fmt` and fails if that changes any file.
- **test** (Linux and Windows): builds the FFI and the SDK, then builds the Rust FFI tests with
  `--no-run`. On Linux it also builds the conformance harness. It runs `make test`, then
  `make examples`.
  - Compatibility step (Linux, last step of **test**): rebuilds the native library without the
    `pat-auth` and `avro` features and runs `MissingPatFeatureIntegrationTests` and
    `MissingAvroFeatureIntegrationTests`.
- **user-experience** (Linux and Windows): builds the SDK and the examples. It runs by default.
  It is skipped when `push.yml` calls the workflow with `run_published_artifact_tests: false`
  (the run that a Rust change starts).

You can view CI results in the GitHub Actions tab of your pull request.

## Makefile Targets

Available make targets:

- `make build` - Build both Rust FFI and .NET SDK
- `make build-rust` - Build only the Rust FFI layer
- `make build-rust-force` - Compatibility alias for `make build-rust`
- `make build-dotnet` - Build only the .NET SDK
- `make clean` - Remove build artifacts
- `make fmt` - Format all code (Rust and .NET)
- `make fmt-dotnet` - Format .NET code
- `make fmt-rust` - Format Rust code
- `make lint` - Run linters on all code
- `make lint-dotnet` - Run .NET lint target (informational currently)
- `make lint-rust` - Run Rust clippy
- `make check` - Run formatting and lint checks
- `make test` - Run all tests
- `make test-rust` - Run Rust tests
- `make test-dotnet` - Run .NET tests
- `make examples` - Build all .NET examples
- `make help` - Show available targets
