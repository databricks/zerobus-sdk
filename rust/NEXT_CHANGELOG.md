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
- Added `ZerobusSdkBuilder::grpc_channel`, which sends all gRPC traffic (every
  stream kind and unary calls) through a caller-supplied channel instead of
  channels the SDK opens, for example a client stack with its own TLS identity,
  service discovery, or tracing and metrics middleware
  ([#146](https://github.com/databricks/zerobus-sdk/issues/146)). The channel is
  a cloneable `tower::Service`. Tonic 0.14 channels work directly. The SDK
  still adds `HeadersProvider` headers and appends its identifier to the
  `user-agent`. `build()` fails with `ZerobusError::InvalidArgument` when it is
  combined with `tls_config`, `no_tls`, or `connector_factory`. The default
  transport is unchanged.

### Bug Fixes

### Documentation

- Corrected the `ZerobusSdkBuilder::application_name` and `HeadersProvider`
  docs: a `user-agent` value returned by a headers provider is sent before the
  SDK value, not ignored.

### Internal Changes

### Breaking Changes

### Deprecations

### API Changes

- Added `ZerobusSdkBuilder::grpc_channel` and `GrpcRequestBody`.

- Added `ZerobusSdkBuilder::producer_id`.
