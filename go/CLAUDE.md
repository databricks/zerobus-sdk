# Go SDK

Go wrapper around the Rust core via cgo and the C FFI library.

## Client code patterns (performance)

When writing or reviewing client/example code, follow the idiomatic async flow.
`IngestRecordOffset()` and `IngestRecordsOffset()` (on `ZerobusStream`), as well as
`IngestBatch()` (on `ZerobusArrowStream`), return as soon as the record is queued;
the SDK sends it and tracks its acknowledgment in the background.

- Ingest in a loop, then call `Flush()` to confirm durability — once for a
  bounded batch, or periodically for a long-running stream.
- Acks are ordered, so if you only need to confirm a group of records, call
  `WaitForOffset()` on the LAST offset — it confirms all prior offsets too.
- Use `WaitForOffset()` when a specific record must be confirmed before
  continuing; prefer `Flush()` for bulk durability. Avoid calling
  `WaitForOffset()` after every record in a tight loop, since that limits
  throughput to one record per round-trip.
- `StreamConfigurationOptions.AckCallback` (Beta) receives acks in the
  background; it does not replace the final `Flush()`.

## Structure

```
go/
├── zerobus.go       # Public API (ZerobusSdk, ZerobusStream)
├── ffi.go           # cgo bindings — calls C functions from zerobus.h
├── arrow_ffi.go     # Arrow Flight cgo bindings
├── arrow_stream.go  # Arrow stream public API
├── pat.go           # PAT auth API and cgo binding (zerobus_pat build tag only)
├── ack.go           # Acknowledgment types and the AckCallback interface
├── ack_registry.go  # AckCallback registry keyed by ack_user_data
├── errors.go        # ZerobusError
├── types.go         # Configuration types
├── build.go         # Build tags and cgo link directives
├── build_rust.sh    # Script to build the Rust FFI library
├── lib/             # Pre-built static libraries per platform
│   ├── linux_amd64/libzerobus_ffi.a
│   ├── linux_arm64/libzerobus_ffi.a
│   ├── darwin_amd64/libzerobus_ffi.a
│   ├── darwin_arm64/libzerobus_ffi.a
│   └── windows_amd64/libzerobus_ffi.a
├── tests/           # Integration tests
└── examples/        # Usage examples
```

## Build commands

Run from `go/`:

- `make build` — Build Rust FFI lib + Go SDK
- `make build-rust` — Build only Rust FFI layer
- `make build-go` — Build Rust FFI (via `build-rust`) then the Go SDK
- `make test` — Run Rust tests, then Go tests without and with the `zerobus_pat` tag
- `make test-go-pat` — Run only the Go tests with the `zerobus_pat` tag
- `make lint` — go vet + cargo clippy
- `make fmt` — gofmt + cargo fmt

Go builds, lints, and tests the FFI with the `eos` and `pat-auth` Cargo features.

## PAT auth build tag

PAT auth (Private Preview) is opt-in: `pat.go`, the PAT tests, and `examples/json/pat`
build only with `-tags zerobus_pat`. cgo links the C wrapper of every FFI function a
compiled file calls, so an untagged build must never call a `pat-auth`-only symbol, or
OAuth-only programs stop linking against an archive built without `pat-auth`. Keep such
calls in `//go:build zerobus_pat` files; CI fails if an untagged file names
`zerobus_sdk_create_stream_with_pat`. cgo preambles are per file, so `pat.go` declares
the extern with `void*` for the SDK handle, options, and result, and gets its result
from `newCResult()` in `ffi.go`, instead of redeclaring `ffi.go`'s structs. Builds with the tag need
an archive built with `pat-auth` (`go generate` or `make build-rust`).

## FFI boundary: cgo + static linking

This is the most memory-management-sensitive wrapper. Key considerations:

### Memory ownership

- **Opaque pointers**: Go holds `unsafe.Pointer` to Rust-allocated `CZerobusSdk` / `CZerobusStream`. Rust owns the memory.
- **Explicit free required**: `zerobus_sdk_free()`, `zerobus_stream_free()`, `zerobus_arrow_stream_free()`.
- **Finalizers**: Both `ZerobusSdk` and `ZerobusStream` register `runtime.SetFinalizer` for GC-triggered cleanup, but explicit `Free()`/`Close()` is preferred for deterministic resource release.
- **`runtime.KeepAlive`**: a method that reads `s.ptr` (or `st.ptr`) and passes it to an FFI call must call `runtime.KeepAlive` on the receiver after the call. Otherwise the receiver is unreachable during the call, and its finalizer can free the native object while Rust still uses it. Never store a native pointer apart from its owner (as `RecordAck` once did); hold the owner instead. Every `ZerobusStream` method gets the pointer from `enter()`, returns the closed error when it fails, and defers `leave()`.
- **Error strings**: C-allocated error messages (`CResult.error_message`) must be freed via `zerobus_free_error_message()` after converting to Go string with `C.GoString()`.

### Memory pinning (critical)

Go's GC can relocate heap objects. When passing Go memory to C:
- `runtime.Pinner` is used to pin Go slices/pointers before passing to Rust.
- Every FFI function that passes Go data uses: create pinner → pin → call C → defer unpin.
- **Never remove `runtime.Pinner` calls** — doing so causes "cgo argument has Go pointer to unpinned Go pointer" panics.
- Requires Go 1.21+ (the `runtime.Pinner` API).

### Handle ownership for callbacks

When using custom `HeadersProvider` (instead of default OAuth):
- A `cgo.Handle` wraps the Go interface value and prevents GC collection.
- The handle stays a `C.uintptr_t` on the Go side. Only the C stubs in the cgo preambles
  convert it to and from the FFI's `void* user_data`: a handle held in a pointer-typed Go
  variable can make the runtime throw `invalid pointer found on stack`.
- The handle is passed to the FFI as `user_data`, and its **ownership is handed to
  the FFI** along with a `free_user_data` destroy callback (`goFreeHeadersProvider`).
  The FFI invokes it exactly once on every path, after the last `get_headers`
  returns, which can be after a failed create returns — and that is where
  `handle.Delete()` runs. The Go side must therefore **never** call `handle.Delete()`
  itself, not even when create fails; doing so would double-delete the `cgo.Handle`
  (panic).
- This replaces the older per-stream handle registry: freeing the handle on `close()`
  could race a recovery `get_headers` still running on a worker thread (use-after-free).
- Leaking a handle leaks the Go `HeadersProvider` object and any resources it holds.
- `CreateStreamWithFederatedToken` / `CreateArrowStreamWithFederatedToken` follow the same
  contract: each create wraps the `*FederatedToken` in a new `cgo.Handle`, and the FFI releases
  it via `goFreeIdpTokenSupplier`.
- Everything a callback hands the FFI to free is allocated by the FFI: strings
  (`CIdpToken`, `CHeader` keys and values, error messages) with `ffiCString` /
  `ffiErrorCString` (`zerobus_alloc_cstring`), and the header array with
  `zerobus_alloc_header_array`. Never `C.CString` or `C.malloc`: on Windows the two
  heaps can differ. `ffiCString` returns nil for a NUL byte, which is an error, not a
  truncated value. A header error message must never be nil (nil reads as success), so use
  `ffiErrorCString`.
- Both callbacks recover panics (`callHeadersProvider`, `callIdpTokenSupplier`), so
  none unwinds into Rust.

For an `AckCallback` (`ack_registry.go`):
- `ack_user_data` is an integer key into `ackCallbacks`, not a `cgo.Handle`. The
  ordinary-stream ack ABI has no free hook, so a callback can still arrive while
  or after the stream is freed; a lookup miss just returns, where a deleted
  `cgo.Handle` would panic across C.
- The key is registered before the native create, removed on a failed create, and
  removed in `Close()` before the native free. Each entry counts its running
  dispatches and closes at `Close()`: no callback starts after `Close()` returns,
  and the native free runs in the background if a callback still runs. The C
  trampolines convert it to and from `void*`, so no Go pointer reaches C.
- The `//export` shims `goAckOnAck`/`goAckOnError` only convert arguments; the
  pure-Go `dispatchAck`/`dispatchError` (`ack_registry.go`, testable without cgo)
  do the lookup and recover panics: one unwinding into Rust aborts the process.

### Arrow batch cleanup

- `zerobus_arrow_free_batch_array()` must be called after reading unacknowledged batches.
- Arrow streams with custom headers use the same FFI-owned handle destroy path.

## Breaking change rules

Public API is everything exported (capitalized) in the `go/` package:

- Removing or renaming exported types, functions, methods, or struct fields is breaking.
- Changing function signatures is breaking.
- Deprecate with `// Deprecated: Use X instead.` godoc comment.
- Go module versioning follows git tags (`go/v*`). Major version changes require a `/v2` module path suffix.

## Performance notes

- cgo calls have ~100-200ns overhead per invocation. Batch APIs (`IngestProtoRecords`, `IngestJsonRecords`) amortize this.
- Record data (`[]byte` for proto, `string` for JSON) is pinned and passed by pointer — no extra copy beyond what cgo requires.
- The static FFI library is linked at build time. No runtime loading overhead.

## Thread safety

Go SDK is safe for concurrent use from multiple goroutines. Internal synchronization handles concurrent `Ingest` calls.

## Changelog and documentation

- Every PR must update `go/NEXT_CHANGELOG.md` under the appropriate section if it changes user-facing behavior.
- Update `go/README.md` if the change affects usage, setup, or API surface.
- Add or update examples in `go/examples/` for new or modified APIs.
- Add godoc comments for all new exported types, functions, and methods.

## Release

- Version source: git tag only (no version file in Go).
- Dispatch `release-go.yml` (`workflow_dispatch`) on the version-bump branch. It builds FFI archives from `rust/` with `eos` and `pat-auth` and uploads `go-lib-*` artifacts; it does not create a tag, and pushing `go/v*` does not start it. Commit the `.a` files into `go/lib/` on that branch, merge, then create the signed `go/v<semver>` tag once on the merge commit.
- Go modules resolve via git (pkg.go.dev needs no registry upload). The tagged commit is the module, so `go/lib/` must already be in git before the tag. Never move a `go/v*` tag (Go checksum database).
- The publisher Go job scans and uploads `go-libs-scanned`. It is not the source of the tagged libs and does not cut a GitHub Release.
- Do not wait on an `ffi/v*` GitHub Release. That release is for C++/FFI consumers; Go rebuilds FFI from `rust/` on the version-bump branch.
- On version bump PR: move `NEXT_CHANGELOG.md` contents to `CHANGELOG.md`, reset `NEXT_CHANGELOG.md`.

## Config

- Go >= 1.21 required
- CGO_ENABLED=1 required
- Rust toolchain required for building FFI from source
