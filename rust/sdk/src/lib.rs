//! # Databricks Zerobus Ingest SDK
//!
//! A high-performance Rust client for streaming data ingestion into Databricks Delta tables.
//!
//! ## Quick Start
//!
//! ```rust,ignore
//! use databricks_zerobus_ingest_sdk::{ZerobusSdk, JsonValue};
//!
//! let sdk = ZerobusSdk::builder()
//!     .endpoint(zerobus_endpoint)
//!     .unity_catalog_url(uc_endpoint)
//!     .build()?;
//!
//! let mut stream = sdk
//!     .stream_builder()
//!     .table("catalog.schema.table")
//!     .oauth(client_id, client_secret)
//!     .json()
//!     .build()
//!     .await?;
//!
//! // Idiomatic flow: ingest in a loop, then flush() once to confirm the batch.
//! for my_record in records {
//!     stream.ingest_record_offset(JsonValue(my_record)).await?;
//! }
//! stream.flush().await?; // Returns once every queued record is acknowledged.
//!
//! stream.close().await?;
//! ```
//!
//! See the `examples/` directory for complete working examples.

#[cfg(feature = "avro")]
use std::sync::Arc;

#[allow(dead_code, clippy::enum_variant_names)]
mod proto {
    pub mod databricks {
        pub mod zerobus {
            include!(concat!(env!("OUT_DIR"), "/databricks.zerobus.rs"));
        }
    }
}
use proto::databricks;

/// The generated wire-protocol module is private. Stable rustdoc doesn't check
/// the pinned error code; nightly does.
///
/// ```compile_fail,E0603
/// use databricks_zerobus_ingest_sdk::databricks;
/// ```
#[cfg(doctest)]
struct GeneratedProtoIsPrivate;

#[cfg(feature = "avro")]
mod avro_prepare;
mod backoff;
mod builder;
mod callbacks;
mod client_warnings;
mod default_token_factory;
mod dynamic_proto;
mod errors;
mod grpc_channel;
mod grpc_status;
mod headers_provider;
mod landing_zone;
mod multiplexed_stream;
mod offset_generator;
#[cfg(feature = "eos")]
mod persistent_stream;
mod proxy;
mod record_types;
pub mod schema;
mod sdk;
#[cfg(feature = "arrow-flight")]
mod stats;
mod stream;
mod stream_configuration;
pub mod stream_options;
mod stream_stats;
mod tls_config;
mod token_cache;
mod unary_client;

#[cfg(feature = "avro")]
pub use apache_avro::types::Value as AvroValue;
#[cfg(feature = "eos")]
pub use builder::PersistentStreamBuilder;
pub use builder::UnaryClientBuilder;
pub use builder::{MultiplexedStreamBuilder, StreamBuilder, ZerobusSdkBuilder};
pub use callbacks::AckCallback;
pub use default_token_factory::{DefaultTokenFactory, OAuthToken};
pub use dynamic_proto::{
    message_descriptor, missing_required_fields, DynamicMessage, DynamicRecord, IntoDynamicValue,
    MessageDescriptor, Value,
};
pub use errors::{SchemaValidationCause, ZerobusError};
pub use grpc_status::{GrpcCode, GrpcStatus};
#[cfg(feature = "testing")]
pub use headers_provider::NoAuthHeadersProvider;
#[cfg(feature = "pat-auth")]
pub use headers_provider::PatHeadersProvider;
pub use headers_provider::{
    FederatedTokenProvider, HeadersProvider, IdpTokenCallback, IdpTokenSupplier,
    OAuthHeadersProvider,
};
#[cfg(feature = "arrow-flight")]
pub use multiplexed_stream::MultiplexedArrowStream;
pub use multiplexed_stream::{MessageId, MultiplexedStream};
pub use offset_generator::{OffsetId, OffsetIdGenerator};
#[cfg(feature = "eos")]
pub use persistent_stream::PersistentStream;
pub use proxy::{ConnectorFactory, ProxyConnector};
#[doc(hidden)]
pub use record_types::PreparedInput;
#[cfg(feature = "avro")]
pub use record_types::{AvroBytes, AvroEncodedRecord, AvroRecord};
pub use record_types::{
    BatchRecords, BatchRecordsIntoIter, EncodedBatch, EncodedBatchIter, EncodedRecord,
    JsonEncodedRecord, JsonString, JsonValue, ProtoBytes, ProtoEncodedRecord, ProtoMessage,
};
pub use sdk::{ZerobusSdk, DEFAULT_SDK_IDENTIFIER};
#[cfg(feature = "arrow-flight")]
pub use stats::{
    channel_exporter, BatchStats, ChannelExporter, ReconnectReason, StatsExporter, StreamStat,
};
#[cfg(feature = "testing")]
pub use stream::CallbackHandlerHarness;
pub use stream::ZerobusStream;
// The Arrow crates the SDK is built against. Building batches and schemas
// through these paths keeps a caller on the SDK's Arrow version without an
// Arrow dependency of its own; mixing types from two Arrow majors fails to
// compile.
/// `arrow-array` at the version the SDK is built against: array builders and
/// [`RecordBatch`].
#[cfg(feature = "arrow-flight")]
pub use arrow_array;
/// `arrow-ipc` at the version the SDK is built against. For compression, use
/// [`ArrowCompression`]; [`CompressionType`](arrow_ipc::CompressionType) is
/// only for the deprecated `ipc_compression` setter and option field.
#[cfg(feature = "arrow-flight")]
pub use arrow_ipc;
/// `arrow-schema` at the version the SDK is built against: `Schema`, `Field`
/// and `DataType`.
#[cfg(feature = "arrow-flight")]
pub use arrow_schema;
#[cfg(feature = "arrow-flight")]
pub use stream::{
    ArrowCompression, ArrowDictionaryHandling, ArrowSchema, ArrowStreamConfigurationOptions,
    DataType, Field, RecordBatch, TimeUnit, ZerobusArrowStream,
};
pub use stream_configuration::{RecordType, StreamConfigurationOptions};
pub use stream_stats::{LastStreamError, StreamStats, StreamStatsReader};
#[cfg(feature = "testing")]
pub use tls_config::NoTlsConfig;
pub use tls_config::{SecureTlsConfig, TlsConfig, TlsSettings};
pub use unary_client::{UnaryClient, UnaryIngestResult};

#[cfg(feature = "zeroparser")]
pub mod zeroparser;

#[cfg(feature = "internal-arrow-c-data")]
#[doc(hidden)]
pub mod internal;

/// The type of the stream connection created with the server.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum StreamType {
    /// Ephemeral streams exist only for the duration of the connection.
    /// They are not persisted and are not recoverable.
    Ephemeral,
    /// Persistent (Eos) streams are durable and recoverable: the server records
    /// the stream identity and its committed offset, so a client can reconnect
    /// after a crash and continue from that offset. Created via
    /// `ZerobusSdk::persistent_stream_builder` behind the `eos` feature. In
    /// development: this API can change.
    Persistent,
}

/// The Avro writer schema in the two forms the SDK needs: the raw JSON sent to the server
/// on stream creation, and the parsed schema used to encode records at ingest. Held
/// together so the two always coexist.
#[cfg(feature = "avro")]
#[derive(Debug)]
pub(crate) struct AvroSchema {
    pub(crate) json: String,
    pub(crate) parsed: apache_avro::Schema,
    /// Whether the encode pre-pass has anything to correct (a `decimal` node, or a non-ASCII
    /// string default on a `bytes`/`fixed` field). When false, records resolve directly with no
    /// per-record work (the common case).
    pub(crate) needs_prepare: bool,
    /// Named types for `Ref` resolution in the pre-pass, owned so they don't borrow `parsed`.
    /// Empty unless the schema has `Ref`s. Built once per stream.
    pub(crate) names: crate::avro_prepare::Names,
}

#[cfg(feature = "avro")]
impl AvroSchema {
    /// Builds the schema and the encode pre-pass metadata once (the schema is fixed for the
    /// stream's life, so this is kept off the per-record path).
    pub(crate) fn new(json: String, parsed: apache_avro::Schema) -> Self {
        let (needs_prepare, names) = crate::avro_prepare::precompute(&parsed);
        Self {
            json,
            parsed,
            needs_prepare,
            names,
        }
    }

    /// Encodes an Avro value against the writer schema: the pre-pass (only when the schema needs
    /// it), then resolve and write. The ingest path and the pre-pass tests both go through here,
    /// so the tests exercise the real wiring.
    #[allow(clippy::result_large_err)]
    pub(crate) fn encode(&self, value: apache_avro::types::Value) -> ZerobusResult<Vec<u8>> {
        // The common case (no decimal, no non-ASCII bytes/fixed default) resolves directly.
        let value = if self.needs_prepare {
            crate::avro_prepare::prepare(value, &self.parsed, &self.names)?
        } else {
            value
        };
        value
            .resolve(&self.parsed)
            .and_then(|resolved| {
                apache_avro::writer::datum::GenericDatumWriter::builder(&self.parsed)
                    .build()?
                    .write_value_to_vec(resolved)
            })
            .map_err(|e| ZerobusError::AvroEncodingError(e.to_string()))
    }
}

/// The properties of the table to ingest to.
///
/// Configure the table via the builder API:
/// `sdk.stream_builder().table("catalog.schema.table").compiled_proto(descriptor)`.
///
/// # Common errors:
/// -`InvalidTableName`: table_name contains invalid characters or doesn't exist
/// -`PermissionDenied`: insufficient permissions to write to the specified table
/// -`InvalidArgument`: invalid or missing descriptor_proto or auth token
#[derive(Debug, Clone)]
pub(crate) struct TableProperties {
    pub(crate) table_name: String,
    pub(crate) descriptor_proto: Option<prost_types::DescriptorProto>,
    pub(crate) message_descriptor: Option<MessageDescriptor>,
    #[cfg(feature = "avro")]
    pub(crate) avro_schema: Option<Arc<AvroSchema>>,
}

pub type ZerobusResult<T> = Result<T, ZerobusError>;
