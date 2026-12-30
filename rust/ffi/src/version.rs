//! Version, ABI, feature and struct-size queries for the C API.
//!
//! These entry points let a caller verify at load time that the linked
//! library matches the header it was built against.

use crate::{
    CArrowBatchArray, CArrowStreamConfigurationOptions, CHeader, CHeaders, CIdpToken, CLogRecord,
    CRecord, CRecordArray, CResult, CStreamAuth, CStreamConfigurationOptions, CStreamStat,
    CStreamStats, CZerobusToken,
};
use std::os::raw::c_char;

/// The crate version as a NUL-terminated C string, valid for the life of the
/// process.
static FFI_VERSION: &[u8] = concat!(env!("CARGO_PKG_VERSION"), "\0").as_bytes();

/// ABI version of the C API. Bumped only on a breaking change to a struct
/// layout or a function signature; additive changes keep the value.
pub const ZEROBUS_FFI_ABI_VERSION: u32 = 5;

/// Feature bit for the personal access token entry points (the `pat-auth`
/// feature).
pub const ZEROBUS_FEATURE_PAT_AUTH: u64 = 1 << 0;

/// Feature bit for the persistent stream entry points (the `eos` feature).
pub const ZEROBUS_FEATURE_EOS: u64 = 1 << 1;

/// Feature bit for the Avro stream entry points (the `avro` feature).
pub const ZEROBUS_FEATURE_AVRO: u64 = 1 << 2;

/// `CResult`.
pub const ZEROBUS_STRUCT_RESULT: i32 = 1;
/// `CStreamConfigurationOptions`.
pub const ZEROBUS_STRUCT_STREAM_CONFIGURATION_OPTIONS: i32 = 2;
/// `CRecord`.
pub const ZEROBUS_STRUCT_RECORD: i32 = 3;
/// `CRecordArray`.
pub const ZEROBUS_STRUCT_RECORD_ARRAY: i32 = 4;
/// `CHeader`.
pub const ZEROBUS_STRUCT_HEADER: i32 = 5;
/// `CHeaders`.
pub const ZEROBUS_STRUCT_HEADERS: i32 = 6;
/// `CArrowStreamConfigurationOptions`.
pub const ZEROBUS_STRUCT_ARROW_STREAM_CONFIGURATION_OPTIONS: i32 = 7;
/// `CArrowBatchArray`.
pub const ZEROBUS_STRUCT_ARROW_BATCH_ARRAY: i32 = 8;
/// `CZerobusToken`.
pub const ZEROBUS_STRUCT_TOKEN: i32 = 9;
/// `CIdpToken`.
pub const ZEROBUS_STRUCT_IDP_TOKEN: i32 = 10;
/// `CStreamAuth`.
pub const ZEROBUS_STRUCT_STREAM_AUTH: i32 = 11;
/// `CLogRecord`.
pub const ZEROBUS_STRUCT_LOG_RECORD: i32 = 12;
/// `CSchemaFetchOptions`.
pub const ZEROBUS_STRUCT_SCHEMA_FETCH_OPTIONS: i32 = 13;
/// `CStreamStat`.
pub const ZEROBUS_STRUCT_STREAM_STAT: i32 = 14;
/// `CStreamStats`.
pub const ZEROBUS_STRUCT_STREAM_STATS: i32 = 15;

/// Returns the library version as a static NUL-terminated string. The caller
/// must not free it. Safe to call from any thread, before any other call.
// Not wrapped in `ffi_guard`: the body returns a static string and cannot panic.
#[no_mangle]
pub extern "C" fn zerobus_ffi_version() -> *const c_char {
    FFI_VERSION.as_ptr() as *const c_char
}

/// Returns the ABI version of the library. Callers compare it with the
/// `ZEROBUS_FFI_ABI_VERSION` they were built against. A different value means
/// the library does not match this header; do not call other functions. Safe
/// to call from any thread, before any other call.
// Not wrapped in `ffi_guard`: the body returns a constant and cannot panic.
#[no_mangle]
pub extern "C" fn zerobus_ffi_abi_version() -> u32 {
    ZEROBUS_FFI_ABI_VERSION
}

/// Returns the feature bits of the features compiled into the library, from
/// the `ZEROBUS_FEATURE_*` values. Bits for features not compiled in are
/// clear. Unknown bits are reserved; callers must ignore them. Safe to call
/// from any thread, before any other call.
// Not wrapped in `ffi_guard`: the body only combines constants and cannot panic.
#[no_mangle]
pub extern "C" fn zerobus_ffi_features() -> u64 {
    let mut features: u64 = 0;
    if cfg!(feature = "pat-auth") {
        features |= ZEROBUS_FEATURE_PAT_AUTH;
    }
    if cfg!(feature = "eos") {
        features |= ZEROBUS_FEATURE_EOS;
    }
    if cfg!(feature = "avro") {
        features |= ZEROBUS_FEATURE_AVRO;
    }
    features
}

/// Returns the size in bytes of the public struct selected by `kind`, one of
/// the `ZEROBUS_STRUCT_*` values (one per public struct a caller can mirror by
/// value), or 0 for an unknown kind. Safe to call from any thread, before any
/// other call.
// Not wrapped in `ffi_guard`: the body is a pure match over constants and cannot panic.
#[no_mangle]
pub extern "C" fn zerobus_ffi_struct_size(kind: i32) -> usize {
    match kind {
        ZEROBUS_STRUCT_RESULT => std::mem::size_of::<CResult>(),
        ZEROBUS_STRUCT_STREAM_CONFIGURATION_OPTIONS => {
            std::mem::size_of::<CStreamConfigurationOptions>()
        }
        ZEROBUS_STRUCT_RECORD => std::mem::size_of::<CRecord>(),
        ZEROBUS_STRUCT_RECORD_ARRAY => std::mem::size_of::<CRecordArray>(),
        ZEROBUS_STRUCT_HEADER => std::mem::size_of::<CHeader>(),
        ZEROBUS_STRUCT_HEADERS => std::mem::size_of::<CHeaders>(),
        ZEROBUS_STRUCT_ARROW_STREAM_CONFIGURATION_OPTIONS => {
            std::mem::size_of::<CArrowStreamConfigurationOptions>()
        }
        ZEROBUS_STRUCT_ARROW_BATCH_ARRAY => std::mem::size_of::<CArrowBatchArray>(),
        ZEROBUS_STRUCT_TOKEN => std::mem::size_of::<CZerobusToken>(),
        ZEROBUS_STRUCT_IDP_TOKEN => std::mem::size_of::<CIdpToken>(),
        ZEROBUS_STRUCT_STREAM_AUTH => std::mem::size_of::<CStreamAuth>(),
        ZEROBUS_STRUCT_LOG_RECORD => std::mem::size_of::<CLogRecord>(),
        ZEROBUS_STRUCT_SCHEMA_FETCH_OPTIONS => {
            std::mem::size_of::<crate::proto_schema::CSchemaFetchOptions>()
        }
        ZEROBUS_STRUCT_STREAM_STAT => std::mem::size_of::<CStreamStat>(),
        ZEROBUS_STRUCT_STREAM_STATS => std::mem::size_of::<CStreamStats>(),
        _ => 0,
    }
}
