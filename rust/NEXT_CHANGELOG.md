# NEXT CHANGELOG

## Release v3.5.0

### Major Changes

### New Features and Improvements

- Added `ZerobusSdkBuilder::producer_id`, which sets a producer id: the name of
  the application or component that writes the data. The SDK sends it as a
  `producer/<id>` token in the `user-agent` header of every request, unary
  calls included, after the SDK prefix and before the application name. A
  blank value means no producer id, and the last call wins. `build()` trims
  the id, then fails with `ZerobusError::InvalidArgument` if it is longer than
  128 bytes or holds a character outside ASCII letters, digits and
  ``!#$%&'*+-.^_`|~/``. If a headers provider also sends a `producer/` token,
  the server uses the provider's token, because the provider value comes first
  in the header
  ([#1221](https://github.com/databricks/zerobus-sdk/issues/1221)). `build()`
  also fails if a producer id is set and the application name is not ASCII. A
  `user-agent` from a headers provider must be ASCII: the SDK does not check
  it, and the server drops a non-ASCII `user-agent`. The default `user-agent`
  is unchanged.
- Added `ArrowSchemaOptions::omit_columns_with_defaults` (`arrow-flight` feature).
  When set, `arrow_schema_from_uc_columns_with_options` and
  `arrow_schema_from_uc_schema_with_options` leave out top-level columns that have a
  column `DEFAULT` value, so the server can fill the default for them. The default is
  `false`, so existing callers see no change; it may become `true` in a future release.

### Bug Fixes

### Documentation

- Corrected the `ZerobusSdkBuilder::application_name` and `HeadersProvider`
  docs: a `user-agent` value returned by a headers provider is sent before the
  SDK value, not ignored.

### Internal Changes

- Added a JNI accessor, `nativeThrowTerminalCause`, that reads a failed stream's terminal
  cause. It is backed by two internal getters, `ZerobusStream::published_error()` and the
  Arrow stream's `terminal_error()`, that return the cause if the stream failed on its own.
  Both getters are `#[doc(hidden)]` and for the bindings only, not user API. The native ABI
  is now 7; release a `jni/v*` build from this source before the next Java release.

- Added an internal shared-reference Arrow close for native bindings.

- Added an internal IPC batch decoder for native bindings, so they can decode
  before scheduling an async ingest.

### Breaking Changes

### Deprecations

### API Changes

- Added `ZerobusSdkBuilder::producer_id`.
