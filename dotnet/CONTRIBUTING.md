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
- Rust linting via `cargo clippy --all --features pat-auth -- -D warnings`
- .NET lint target currently prints a message and does not run standalone analyzers

## Testing

Run the full test suite:

```bash
make test
```

This runs:
- Rust FFI tests via `cargo test --features pat-auth`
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

Integration tests use a mock gRPC server and exercise the SDK through the native FFI layer.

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
- `build_native.sh`, the release workflow's Linux and Windows builds, and
  `make lint` / `make test` use the FFI's `pat-auth` feature. It exports the PAT
  entry points that `src/Zerobus/Native/` binds. Build the macOS release libraries
  with this feature too, as described below.
- To skip automatic native build when a prebuilt library is already present, use the
  command below. PAT factories require the library to be built with `--features pat-auth`;
  OAuth and custom-headers factories work without it.
  ```bash
  dotnet build -p:SkipNativeBuild=true
  ```
- The script invokes Cargo on every build so that Cargo can detect changes to any
  dependency and apply the correct features. `--force` remains a compatibility alias.

## Release: macOS native libraries

1. On a Mac, check out the same commit as the release workflow ref. Install the
   Rust targets, then build both libraries from the repository's `rust/` directory:

   ```bash
   rustup target add x86_64-apple-darwin aarch64-apple-darwin
   MACOSX_DEPLOYMENT_TARGET=10.12 cargo build --release -p zerobus-ffi --features pat-auth --target x86_64-apple-darwin
   MACOSX_DEPLOYMENT_TARGET=11.0 cargo build --release -p zerobus-ffi --features pat-auth --target aarch64-apple-darwin
   ```

2. Set the install name and re-sign each library. Run these commands from `rust/`:

   ```bash
   for triple in x86_64-apple-darwin aarch64-apple-darwin; do
     lib="target/$triple/release/libzerobus_ffi.dylib"
     install_name_tool -id @rpath/libzerobus_ffi.dylib "$lib"
     codesign --force --sign - "$lib"
     codesign --verify "$lib"
   done
   ```

3. Smoke-test each signed library on a Mac with the matching CPU. Use the same
   commit on each Mac. Install the .NET 8 and .NET 10 runtimes; the test project
   targets both. For the arm64 test, use a native arm64 `dotnet` and check that
   `dotnet --info` shows RID `osx-arm64`. Under Rosetta, the RID is `osx-x64`,
   so the test does not load the arm64 library. Copy the signed library to the
   matching `rust/target/<triple>/release/` path on that Mac if necessary.

   From `dotnet/`, set the values for an x64 Mac:

   ```bash
   rid=osx-x64; triple=x86_64-apple-darwin
   ```

   Or set the values for an arm64 Mac:

   ```bash
   rid=osx-arm64; triple=aarch64-apple-darwin
   ```

   Then run the test:

   ```bash
   mkdir -p "src/Zerobus/runtimes/$rid/native"
   cp "../rust/target/$triple/release/libzerobus_ffi.dylib" "src/Zerobus/runtimes/$rid/native/"
   dotnet test tests/Zerobus.Tests -p:SkipNativeBuild=true
   ```

   The unit tests load the library. They need no server or credentials.

4. From the build Mac's `rust/` directory, make the release asset names:

   ```bash
   cp target/x86_64-apple-darwin/release/libzerobus_ffi.dylib libzerobus_ffi-osx-x64.dylib
   cp target/aarch64-apple-darwin/release/libzerobus_ffi.dylib libzerobus_ffi-osx-arm64.dylib
   ```

   Upload both files to a GitHub release. Pass its tag as `macos-binaries-release`
   when you run the .NET release workflow.

## NuGet lock files

Direct package versions live in `Directory.Packages.props`. The full restore graph (including transitives) is pinned in `packages.lock.json` next to each project that restores NuGet packages (the SDK, tests, and the Protobuf example). JSON examples have no package references and do not use lock files. CI restore runs in locked mode and fails if those files are stale.

After changing a version in `Directory.Packages.props`, regenerate the lock files:

```bash
dotnet restore
```

Commit the updated `packages.lock.json` files with the version change.

## Continuous Integration

All pull requests must pass CI checks.

Typical checks include:

- **formatting**: `dotnet format` and `cargo fmt`
- **lint**: Rust lint (`cargo clippy`)
- **test**: .NET and Rust test suites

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
