// Allow clippy warnings for FFI code where unsafe operations are unavoidable
#![allow(clippy::not_unsafe_ptr_arg_deref)]
#![allow(clippy::type_complexity)]

extern crate libc;

// Module declaration order is load-bearing. cbindgen emits functions in source
// walk order (module declaration order, then top-to-bottom within each module).
// The generated `ffi/zerobus.h` declares the exported functions in that order;
// C symbols link by name, so the order is not an ABI contract, but keeping it
// stable minimises header churn. The exported functions concatenate as: the
// shared header helpers from `common` (`zerobus_alloc_header_array`,
// `zerobus_alloc_cstring`, `zerobus_free_headers`) → arrow fns → builder fns →
// sdk fns → stream fns ending with `zerobus_sdk_create_arrow_stream_with_auth`
// and `zerobus_sdk_recreate_arrow_stream_with_copy_async` → multiplexed stream fns → proto fns → token fns.
// `common` also declares
// the shared types and the header helpers listed above.
//
// A comment between each declaration breaks rustfmt's contiguous-`mod` grouping,
// so it cannot alphabetize them and reorder the generated header.
mod common;
// federated declares callback types only (no exported functions).
mod federated;
// C Data types must precede the Arrow entry points that reference them.
mod arrow_c_data;
// arrow must follow common and arrow_c_data and precede builder/sdk/stream/proto_schema.
mod arrow;
// builder follows arrow.
mod builder;
// sdk follows builder.
mod sdk;
// stream follows sdk.
mod stream;
// multiplexed follows stream, whose builder helpers it reuses.
mod multiplexed;
// proto_schema follows multiplexed.
mod proto_schema;
// token follows sdk and stream.
mod token;
// persistent_stream follows token.
#[cfg(feature = "eos")]
mod persistent_stream;
// logging follows the existing entry points.
mod logging;

// avro follows persistent_stream.
#[cfg(feature = "avro")]
mod avro;
// Keep version queries at their current position in the generated header.
mod version;
// Stats callbacks follow the version queries.
mod telemetry;

// Test module
#[cfg(test)]
mod tests;

pub use arrow::*;
pub use arrow_c_data::*;
#[cfg(feature = "avro")]
pub use avro::*;
pub use builder::*;
pub use common::*;
pub use federated::{CIdpToken, IdpTokenSupplierCallback};
pub use logging::*;
pub use multiplexed::*;
// Re-exported SDK types referenced via `crate::` paths by the test module.
#[cfg(test)]
pub(crate) use databricks_zerobus_ingest_sdk::ZerobusError;
#[cfg(feature = "eos")]
pub use persistent_stream::*;
pub use proto_schema::*;
pub use sdk::*;
pub use stream::*;
pub use telemetry::*;
pub use token::*;
pub use version::*;
