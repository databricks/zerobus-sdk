# NEXT CHANGELOG

## Release v3.6.0

### Major Changes

### New Features and Improvements

- Added `MessageRegistry::from_descriptors` (behind the `zeroparser` feature) for building a registry from a parse root plus sibling/imported top-level messages, each keyed by its package-qualified FQN. This lets the zeroparser decode messages whose root fields reference imported well-known types (e.g. `google.protobuf.Timestamp`, `Duration`, and the wrapper types) that `from_descriptor` alone does not register. `others` takes borrowed `&[(&str, &DescriptorProto)]` pairs.

### Bug Fixes

- `ZerobusStream::close()` called again after an earlier `close()` was cancelled
  while teardown ran now resumes that teardown and returns its flush result. It used
  to flush again or return `Ok(())` at once, even with records still unacknowledged.

### Documentation

### Internal Changes

- Native bindings can close a gRPC stream while in-flight operations retain it. Only teardown takes the shutdown lock.

### Breaking Changes

### Deprecations

### API Changes
