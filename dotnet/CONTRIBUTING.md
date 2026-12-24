# Contributing to the Zerobus SDK for .NET

Please read the [top-level CONTRIBUTING.md](https://github.com/databricks/zerobus-sdk/blob/main/CONTRIBUTING.md) first for general contribution guidelines, pull request process, commit requirements, and DCO/sign-off requirements.

This document covers .NET-specific development setup and workflow.

## Development Setup

### Prerequisites

- Git
- .NET 10 SDK for development and examples. The SDK and tests also target
  `net8.0` for compatibility. Install the .NET 8 runtime alongside the .NET 10
  SDK to run both test targets, or select `-f net10.0` on a test project.
- [Rust](https://rustup.rs/) 1.88 or newer with Cargo
- Bash for `build_native.sh` and Make for the commands below
- On Windows x64, install Git Bash, Visual Studio C++ Build Tools with the
  Windows SDK, and the `x86_64-pc-windows-msvc` Rust target.
- On macOS, install Xcode Command Line Tools.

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

The test projects use NUnit and target both frameworks.

| Location under `tests/` | Coverage |
| --- | --- |
| `Zerobus.Tests/` | Options, authentication, native ABI layout and callback lifetime |
| `Zerobus.IntegrationTests/MockZerobusServer.cs` | Scripted gRPC responses using the shared `rust/sdk/zerobus_service.proto` |
| `Zerobus.IntegrationTests/MockFlightServer.cs` | Arrow Flight submissions and acknowledgments |
| `Zerobus.IntegrationTests/LifecycleRecoveryIntegrationTests.cs` | Close, errors and replay |
| `Zerobus.IntegrationTests/RecreateCallbackIntegrationTests.cs` | Callback reentry and SDK/source disposal during recreation |
| `Zerobus.IntegrationTests/ConcurrentLifetimeIntegrationTests.cs` | Ingestion, disposal and recreation races |
| `Zerobus.IntegrationTests/TlsIntegrationTests.cs` | Mutual TLS and binary metadata |
| `Zerobus.IntegrationTests/ProxyIntegrationTests.cs` | Proxy selection and bypass via `proxy.runsettings` |
| `PackageSmoke/` | .NET 8 and .NET 10 consumers of the packed NuGet artifact, including a Native AOT publish |

The integration tests start loopback servers and call the native library.
They require no Databricks credentials. Run `make examples` to compile every
sample. The conformance harness in `../conformance/harness/dotnet` currently
exercises JSON and protobuf. Use the integration suite for Avro and Arrow.

## Working with the Native FFI Layer

The .NET SDK relies on the Rust FFI library in `../rust/ffi`.

When making FFI-related changes:

1. Update Rust code in `../rust/ffi/src/`
2. Regenerate `../rust/ffi/zerobus.h` with `cargo build --manifest-path ../rust/Cargo.toml -p zerobus-ffi`. Review the generated diff.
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
- The native build explicitly targets `rust/target` by default. Set
  `CARGO_TARGET_DIR` to use another directory. Relative paths resolve from
  `rust/ffi`. This choice takes precedence over Cargo's `build.target-dir` setting.
- Both Avro and the FFI's always-enabled Arrow Flight dependency require Rust 1.88 or newer.

## NuGet lock files

Direct package versions live in `Directory.Packages.props`. The SDK, test projects
and several examples commit a `packages.lock.json` with the resolved dependency
graph. This includes JSON examples that depend on the SDK through a project
reference. CI restores the solution in locked mode.

After changing a version in `Directory.Packages.props`, regenerate the lock files:

```bash
dotnet restore
```

Commit the updated `packages.lock.json` files with the version change.

## Validating the NuGet package

Keep `PackageVersion` (derived from `Version` in the SDK project) aligned with
the release header in `NEXT_CHANGELOG.md`. After release prep moves the notes
to `CHANGELOG.md` and leaves an empty template, the last released version applies.

```bash
bash scripts/check-version.sh
dotnet pack src/Zerobus/Zerobus.csproj -c Release -o ./packages
bash scripts/test-package.sh
```

The smoke test builds and runs a separate consumer on .NET 8 and .NET 10.
It restores the freshly packed version into an isolated NuGet cache and builds
an SDK without credentials. This consumer stays outside the solution and its
locked restore. The Linux arm64 smoke test runs the .NET 10 consumer under QEMU.

On Linux x64, run `bash scripts/test-package.sh --aot` after packing. Install
the [.NET Native AOT prerequisites](https://learn.microsoft.com/dotnet/core/deploying/native-aot/)
first. The test roots the complete SDK for analysis, publishes a .NET 10 native
executable, checks UTF-8 protobuf encoding, and exercises a headers callback
and async error translation without contacting a live service.

The SDK project pins its implicit ILLink analyzer versions for reproducible
locked restores. Update them in `Zerobus.csproj` and regenerate the lock file
when upgrading the analyzer.

### Preparing macOS artifacts

The protected runners build Linux and Windows binaries. The macOS linker also
needs Apple frameworks, so prepare both macOS libraries on matching Macs.

1. Check out the release commit on both Intel and Apple Silicon. Install the
   native .NET 8 and .NET 10 SDKs and the Rust toolchain on each machine.
2. From `dotnet/` run `bash scripts/prepare-macos.sh` on each machine. It builds
   with PAT and Avro, sets the dylib install name, applies an ad hoc signature,
   verifies the signature, runs unit tests, then runs the NuGet smoke test.
3. Attach `packages/libzerobus_ffi-osx-x64.dylib` and
   `packages/libzerobus_ffi-osx-arm64.dylib` to a GitHub Release tagged at that
   commit. Supply the tag as `macos-binaries-release` in **Build .NET SDK**.
   The workflow verifies all seven libraries in the package, their
   architectures and the symbols used by the .NET binding.

## Continuous Integration

All pull requests must pass CI checks.

Typical checks include:

- Formatting via `dotnet format` and `cargo fmt`
- Rust tests and both .NET targets on Linux x64 and Windows x64
- NuGet consumer smoke tests on .NET 8 and .NET 10 for Linux x64 and Windows x64, plus .NET 10 on Linux arm64 under QEMU
- Package version and changelog agreement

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
