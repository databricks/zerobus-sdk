# NEXT CHANGELOG

## Release v1.11.0

### New Features and Improvements

- Added personal access token (PAT) authentication for JSON and protobuf streams
  (Private Preview). PAT authentication for Zerobus requires server-side enablement,
  so it is opt-in: `CreateStreamWithPersonalAccessToken` is compiled only with the
  `zerobus_pat` build tag (`go build -tags zerobus_pat`). A build without the tag
  behaves exactly as before. Call the method with a Databricks PAT created with the
  `zerobus` API scope. The SDK sends the token as given, never refreshes or logs it,
  and fails stream creation or recovery with a non-retryable error once the token is
  rejected, expired, or revoked. An empty or whitespace-only token is rejected before
  connecting. Not available for Arrow Flight streams. A build with
  the tag links only against FFI archives built with the FFI's `pat-auth` feature;
  the archives bundled with this release include it, and in a source checkout
  `go generate` rebuilds archives that lack it. See `examples/json/pat/`
  (`go run -tags zerobus_pat .`).
- Creating an SDK or calling `NewProtoSchemaFromUCJSON` now checks the native
  library's ABI version once per process and fails with an error naming the
  expected and the actual version when the linked `libzerobus_ffi` is
  incompatible.
- Added `WithProducerID`, which sets a producer id: the name of the application or component that
  writes the data. The SDK sends it as a `producer/<id>` token in the user-agent header, after the
  SDK prefix and before the application name. `NewZerobusSdkWithOptions` trims the id, then
  returns a non-retryable error if it is longer than 128 bytes or holds a byte outside ASCII
  letters, digits and ``!#$%&'*+-.^_`|~/``. It also returns one if a producer id is set and the
  application name is not ASCII. A `user-agent` from a headers provider must be ASCII: the SDK
  does not check it, and the server drops a non-ASCII `user-agent`. A blank id means no
  producer id, and the last `WithProducerID` wins.

### Deprecations

### Bug Fixes

- Behavior change (no API change): `Flush()` and `WaitForOffset()` on a failing stream now
  return the stream's real error instead of a generic retryable "Stream closed" error, so a
  terminal cause is no longer reported as retryable.
- Ingest on a stream already failed by a terminal error now returns that error's real
  cause with the correct retryability, the same closed-stream error `Flush()` and
  `WaitForOffset()` report, instead of a synthetic retryable "Stream is closed" error.
  Use-after-close is unchanged: `Close()` frees the stream, so ingest on a closed
  stream still returns the wrapper's non-retryable "Stream has been closed" error
  before reaching the core. Empty batches still return -1 with no error.
  Migration: ingest on a failed stream can now return a non-retryable cause such as
  `PermissionDenied`; stop retrying it and recreate the stream instead.
- Token request errors now include only the HTTP status and the OAuth `error`
  and `error_description` fields (or the Databricks `error_code` and `message`
  fields), each capped at 256 characters with control, whitespace and invisible
  format characters flattened to single spaces, instead of the raw response
  body. A response without these fields is reported as `response body omitted`,
  and one that could not be read as `response body unreadable`. HTTP 408 and 429
  are unchanged: they report the status and any `Retry-After` hint.
  Migration: code that matched the server's raw error text should match those
  fields instead.

### Documentation

- Clarified the custom `HeadersProvider` docs: the SDK uses the returned headers,
  subject to its metadata validation and encoding, and does not require an
  `authorization` header. On gRPC streams (JSON and Protobuf) the SDK does not add
  `x-databricks-zerobus-table-name`, so a custom provider includes it when the
  endpoint needs it; Arrow Flight streams set that header themselves and ignore
  the provider's value.

### Internal Changes

- Added the cgo binding for the FFI's `zerobus_sdk_create_stream_with_pat`, in a file
  compiled only with the `zerobus_pat` build tag, so untagged builds never reference
  the symbol and still link against an FFI archive built without `pat-auth`. The Go
  release workflow, `go generate`, and `make build-rust` build the FFI with `eos` and
  `pat-auth`, and the release workflow checks the archives for the PAT symbol names,
  alongside the federated symbols. Go CI builds, vets, and tests the SDK with and
  without the tag.
- Blocking native stream calls now hold their own reference to the FFI stream handle ([#1322](https://github.com/databricks/zerobus-sdk/issues/1322)).
- Update the result, headers, and IdP token mirrors for native ABI 5; no API or
  behavior change.
- Update the gRPC options mirror for the payload-limit fields, and the Arrow
  options mirror for dictionary handling and its constants. Add the
  `ZEROBUS_ARROW_COMPRESSION_GRPC_ZSTD` define; no API or behavior change.

- Tracks the FFI's growable `CStreamConfigurationOptions` and
  `CArrowStreamConfigurationOptions`: the cgo mirrors set `struct_size` and
  pass their in-flight counts as `uint64_t`. The SDK expects native ABI version
  5. No API or behavior change.

### API Changes

- Added `ZerobusSdk.CreateStreamWithPersonalAccessToken` (Private Preview; compiled
  only with the `zerobus_pat` build tag).
- Added `WithProducerID`.
- Added `StreamConfigurationOptions.OffsetIDSeed` (`*int64`, nil by default) to set the
  offset of the first record of a new persistent stream, from 0 to 2^62. It is honored
  only by `CreatePersistentStream` and `CreatePersistentStreamWithHeadersProvider`
  (in development). A seed above 0 makes `ResumeWatermark()` return the seed minus
  one. Other calls return an error when it is set. The native ABI is unchanged.
