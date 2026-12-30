//! The `ZerobusSdk` client — the entry point for creating ingestion streams.
//!
//! This module owns the shared gRPC channel source and exposes
//! `stream_builder` / `recreate_stream` for consumers. Channels, with their TLS
//! and proxy configuration, are opened in `crate::grpc_channel`. Stream-specific
//! logic lives in `crate::stream`.

use std::sync::{Arc, OnceLock};
use std::time::Duration;

use tracing::{error, info, instrument};

use crate::grpc_channel::GrpcChannelSource;
use crate::proxy::ConnectorFactory;
use crate::stream::ZerobusStream;
use crate::{StreamBuilder, TlsConfig, ZerobusResult, ZerobusSdkBuilder};

#[cfg(feature = "arrow-flight")]
use crate::stream::ZerobusArrowStream;

#[cfg(feature = "arrow-flight")]
pub(crate) struct ArrowRecreateSource {
    table_properties: crate::stream::ArrowTableProperties,
    headers_provider: Arc<dyn crate::HeadersProvider>,
    options: crate::ArrowStreamConfigurationOptions,
    stats_exporter: Option<Arc<dyn crate::stats::StatsExporter>>,
    claim: crate::stream::recreate_claim::RecreateClaim,
}

#[cfg(feature = "arrow-flight")]
impl ArrowRecreateSource {
    /// Claims the stream for one recreate and captures its configuration.
    ///
    /// Call it before the unacknowledged-batch snapshot, so two recreates
    /// cannot both replay the same batches.
    pub(crate) fn capture(stream: &ZerobusArrowStream) -> ZerobusResult<Self> {
        let claim = stream.recreate_state.claim()?;
        Ok(Self {
            table_properties: stream.table_properties.clone(),
            headers_provider: stream.headers_provider(),
            options: stream.options().clone(),
            stats_exporter: stream.stats_exporter(),
            claim,
        })
    }
}

/// Default identifier the SDK sends as the HTTP `user-agent` header on every
/// request. Use [`ZerobusSdkBuilder::application_name`] to append an
/// application suffix.
pub const DEFAULT_SDK_IDENTIFIER: &str = concat!("zerobus-sdk-rs/", env!("CARGO_PKG_VERSION"));

/// How long the unary channel waits without receiving any frame before it
/// sends an HTTP/2 PING. It pings only while a call is in flight, so a call
/// that starts after a longer idle gap pings at once. A silently dropped
/// connection is closed [`UNARY_KEEPALIVE_TIMEOUT`] after such a call starts,
/// and otherwise at most this long plus that timeout after its last frame,
/// instead of when the kernel stops retransmitting, which takes about 15
/// minutes with Linux defaults.
const UNARY_KEEPALIVE_INTERVAL: Duration = Duration::from_secs(30);

/// How long the unary channel waits for the PING reply before it closes the
/// connection.
const UNARY_KEEPALIVE_TIMEOUT: Duration = Duration::from_secs(10);

/// The main interface for interacting with the Zerobus API.
/// # Examples
/// ```rust,ignore
/// // Create SDK using the builder
/// let sdk = ZerobusSdk::builder()
///     .endpoint(server_endpoint)
///     .unity_catalog_url(workspace_url)
///     .build()?;
///
/// // Create a stream via the stream builder
/// let stream = sdk
///     .stream_builder()
///     .table("catalog.schema.table")
///     .oauth("client-id", "client-secret")
///     .compiled_proto(descriptor_proto)
///     .max_inflight_requests(100)
///     .build()
///     .await?;
///
/// // Queue records, then confirm durability once
/// let offset_id = stream.ingest_record_offset(ProtoMessage(row)).await?;
/// stream.flush().await?;
/// ```
#[non_exhaustive]
pub struct ZerobusSdk {
    pub zerobus_endpoint: String,
    pub unity_catalog_url: String,
    /// Created on first use, from the field values at that time.
    shared_stream_channel: OnceLock<Arc<GrpcChannelSource>>,
    /// Channel source shared by every unary client of this SDK, created on
    /// first use. It is separate from `shared_stream_channel`, so unary clients
    /// never share a connection with streams, whatever `connection_per_stream`
    /// says.
    unary_channel: OnceLock<Arc<GrpcChannelSource>>,
    /// HTTP/2 keepalive interval and timeout of the unary channel. Fixed in
    /// production; tests shorten them through the SDK builder.
    pub(crate) unary_keepalive: (Duration, Duration),
    /// Whether JSON/protobuf streams receive dedicated gRPC connections.
    pub(crate) connection_per_stream: bool,
    pub(crate) workspace_id: String,
    pub(crate) tls_config: Arc<dyn TlsConfig>,
    pub(crate) connector_factory: Option<ConnectorFactory>,
    /// Final value sent as the HTTP `user-agent` header on every request,
    /// composed by [`ZerobusSdkBuilder::build`](crate::ZerobusSdkBuilder::build).
    pub(crate) sdk_identifier: Arc<str>,
    /// Shared cache of OAuth tokens, keyed per table, reused across all streams
    /// created from this SDK instance via the default OAuth path.
    pub(crate) token_cache: Arc<crate::token_cache::TokenCache>,
}

impl ZerobusSdk {
    /// Creates a new SDK builder for fluent configuration.
    ///
    /// This is the recommended way to create a `ZerobusSdk` instance.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use databricks_zerobus_ingest_sdk::ZerobusSdk;
    /// let server_endpoint = std::env::var("ZEROBUS_SERVER_ENDPOINT").expect("endpoint must be set");
    /// let workspace_url = std::env::var("DATABRICKS_WORKSPACE_URL").expect("workspace URL must be set");
    ///
    /// let sdk = ZerobusSdk::builder()
    ///     .endpoint(server_endpoint)
    ///     .unity_catalog_url(workspace_url)
    ///     .build()?;
    /// # Ok::<(), databricks_zerobus_ingest_sdk::ZerobusError>(())
    /// ```
    pub fn builder() -> ZerobusSdkBuilder {
        ZerobusSdkBuilder::new()
    }

    /// Creates a new stream builder for configuring an ingestion stream.
    ///
    /// All setters can be called in any order. The builder validates at
    /// `build()` time that table name, authentication, and format have
    /// been configured. Use [`StreamBuilder::validate()`] to check the
    /// configuration without opening a stream.
    ///
    /// # Examples
    ///
    /// ```rust,ignore
    /// // JSON stream with OAuth
    /// let stream = sdk
    ///     .stream_builder()
    ///     .table("catalog.schema.table")
    ///     .oauth("client-id", "client-secret")
    ///     .json()
    ///     .build()
    ///     .await?;
    ///
    /// // Proto stream with custom headers
    /// let stream = sdk
    ///     .stream_builder()
    ///     .table("catalog.schema.table")
    ///     .headers_provider(my_provider)
    ///     .compiled_proto(descriptor)
    ///     .max_inflight_requests(500_000)
    ///     .build()
    ///     .await?;
    /// ```
    pub fn stream_builder(&self) -> StreamBuilder<'_> {
        StreamBuilder::new(self)
    }

    /// Creates a new builder for a persistent (Eos) ingestion stream.
    ///
    /// Beta: this API can change in a minor release. It is available behind the
    /// `eos` feature.
    ///
    /// Persistent streams are durable and recoverable: the server records the
    /// stream identity and its committed offset, so a client can reconnect after
    /// a restart and continue from that offset. Configure the
    /// builder like [`stream_builder`](Self::stream_builder), then call
    /// [`build`](crate::PersistentStreamBuilder::build) to open a new stream or
    /// [`resume`](crate::PersistentStreamBuilder::resume) to reconnect to one by
    /// its `stream_id`.
    ///
    /// # Examples
    ///
    /// ```rust,ignore
    /// let stream = sdk
    ///     .persistent_stream_builder()
    ///     .table("catalog.schema.events")
    ///     .oauth("client-id", "client-secret")
    ///     .json()
    ///     .build()
    ///     .await?;
    /// let id = stream.stream_id().unwrap().to_string(); // persist to resume later
    /// ```
    #[cfg(feature = "eos")]
    pub fn persistent_stream_builder(&self) -> crate::PersistentStreamBuilder<'_> {
        crate::PersistentStreamBuilder::new(StreamBuilder::new(self))
    }

    /// Creates a new builder for a unary ingestion client.
    ///
    /// A unary client is bound to one table and sends each batch as a single
    /// request, without opening a stream. It is meant for clients that ingest
    /// sparsely; for continuous ingestion, use a stream.
    ///
    /// # Examples
    ///
    /// ```rust,ignore
    /// let client = sdk
    ///     .unary_client_builder()
    ///     .table("catalog.schema.events")
    ///     .oauth("client-id", "client-secret")
    ///     .json()
    ///     .build()
    ///     .await?;
    /// ```
    pub fn unary_client_builder(&self) -> crate::UnaryClientBuilder<'_> {
        crate::UnaryClientBuilder::new(self)
    }

    /// Creates a new SDK instance with explicit configuration.
    ///
    /// This is used internally by the builder pattern. `sdk_identifier` is the
    /// fully-resolved value sent as the HTTP `user-agent` header; the builder
    /// is responsible for composing it from the default prefix and any
    /// caller-supplied `producer_id`, `application_name` or override.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new_with_config(
        zerobus_endpoint: String,
        unity_catalog_url: String,
        workspace_id: String,
        tls_config: Arc<dyn TlsConfig>,
        connector_factory: Option<ConnectorFactory>,
        sdk_identifier: Arc<str>,
        token_cache_enabled: bool,
        token_refresh_buffer: Duration,
        connection_per_stream: bool,
    ) -> Self {
        ZerobusSdk {
            zerobus_endpoint,
            unity_catalog_url,
            workspace_id,
            shared_stream_channel: OnceLock::new(),
            unary_channel: OnceLock::new(),
            unary_keepalive: (UNARY_KEEPALIVE_INTERVAL, UNARY_KEEPALIVE_TIMEOUT),
            connection_per_stream,
            tls_config,
            connector_factory,
            sdk_identifier,
            token_cache: Arc::new(crate::token_cache::TokenCache::new(
                token_cache_enabled,
                token_refresh_buffer,
            )),
        }
    }

    /// Recreates a failed stream and re-ingests unacknowledged records.
    ///
    /// This is useful when a stream encounters an error and you want to preserve
    /// unacknowledged records. The method creates a new stream with the same
    /// configuration and automatically re-ingests all records that weren't acknowledged.
    ///
    /// # Arguments
    ///
    /// * `stream` - The failed stream to recreate
    ///
    /// # Returns
    ///
    /// A new `ZerobusStream` with unacknowledged records already submitted.
    ///
    /// Each stream can be recreated once. Recreate the stream that this method
    /// returns, not the source again: a second recreate of the source would
    /// replay the same records twice. If the new stream fails to open or to take
    /// the replay, or this future is dropped before it completes, the source
    /// stays recreatable, so the call can be retried. A failed or dropped replay
    /// may already have re-sent records, so a retry can write them twice.
    ///
    /// # Errors
    ///
    /// * `InvalidStateError` - If the source was already recreated, or another
    ///   recreate of it is running. This error is not retryable.
    /// * Any error from stream creation or re-ingestion.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # use databricks_zerobus_ingest_sdk::*;
    /// # async fn example(sdk: ZerobusSdk, mut stream: ZerobusStream) -> Result<(), ZerobusError> {
    /// match stream.close().await {
    ///     Err(_) => {
    ///         // Stream failed, recreate it
    ///         let new_stream = sdk.recreate_stream(&stream).await?;
    ///         // Continue using new_stream
    ///     }
    ///     Ok(_) => println!("Stream closed successfully"),
    /// }
    /// # Ok(())
    /// # }
    /// ```
    #[instrument(level = "debug", skip_all)]
    pub async fn recreate_stream(&self, stream: &ZerobusStream) -> ZerobusResult<ZerobusStream> {
        // Claim before the snapshot, so two recreates cannot both replay it.
        let claim = stream.recreate_state.claim()?;
        let batches = stream.get_unacked_batches().await?;
        let channel = self.stream_channel_source();
        let new_stream = ZerobusStream::new_stream(
            channel,
            stream.table_properties.clone(),
            Arc::clone(&stream.headers_provider),
            stream.options.clone(),
        )
        .await;

        match new_stream {
            Ok(new_stream) => {
                if let Some(stream_id) = new_stream.stream_id.as_ref() {
                    info!(stream_id = %stream_id, "Successfully recreated ephemeral stream");
                } else {
                    error!("Successfully recreated a stream but stream_id is None");
                }

                for batch in batches {
                    match new_stream.ingest_internal(batch).await {
                        Ok(ack) => {
                            tokio::spawn(ack);
                        }
                        Err(enqueue_error) => {
                            // A replay enqueue can race the replacement's own failure: the enqueue
                            // then fails with its own error rather than the stream's terminal cause.
                            // Prefer the published cause as a guard, so the caller sees the true
                            // (possibly terminal) verdict.
                            return Err(new_stream
                                .published_error()
                                .await
                                .unwrap_or(enqueue_error));
                        }
                    }
                }

                // Only now: a failed or dropped replay leaves the records in the source.
                claim.complete();
                Ok(new_stream)
            }
            Err(e) => {
                error!("Stream recreation failed with error: {}", e);
                Err(e)
            }
        }
    }

    /// Recreates an Arrow Flight stream from a failed or closed stream, replaying any
    /// unacknowledged batches.
    ///
    /// This method is useful when you want to manually recover from a stream failure
    /// or continue ingestion after closing a stream with unacknowledged batches.
    /// It creates a new stream with the same configuration and automatically ingests
    /// any batches that were not acknowledged in the original stream.
    /// The telemetry exporter is shared with the original stream, but logical offsets
    /// and transmission attempts start over. Recreation itself emits no `Reconnected`
    /// event; use separate exporters when stream identity matters to your telemetry.
    ///
    /// # Arguments
    ///
    /// * `stream` - A reference to the failed or closed Arrow Flight stream
    ///
    /// # Returns
    ///
    /// A new `ZerobusArrowStream` with the same configuration, with unacked batches
    /// already queued for ingestion.
    ///
    /// Each stream can be recreated once. Recreate the stream that this method
    /// returns, not the source again: a second recreate of the source would
    /// replay the same batches twice. If the new stream fails to open or to take
    /// the replay, or this future is dropped before it completes, the source
    /// stays recreatable, so the call can be retried. A failed or dropped replay
    /// may already have re-sent batches, so a retry can write them twice.
    ///
    /// # Errors
    ///
    /// * `InvalidStateError` - If the source stream is still active, was already
    ///   recreated, or another recreate of it is running. This error is not
    ///   retryable.
    /// * `CreateStreamError` - If stream creation fails
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # use databricks_zerobus_ingest_sdk::*;
    /// # use arrow_array::RecordBatch;
    /// # async fn example(sdk: ZerobusSdk, mut stream: ZerobusArrowStream) -> Result<(), ZerobusError> {
    /// // Ingest some batches
    /// // ...
    ///
    /// // Stream fails for some reason
    /// match stream.flush().await {
    ///     Err(_) => {
    ///         // Close the failed stream
    ///         stream.close().await.ok();
    ///
    ///         // Recreate and retry
    ///         let new_stream = sdk.recreate_arrow_stream(&stream).await?;
    ///         new_stream.flush().await?;
    ///     }
    ///     Ok(_) => {}
    /// }
    /// # Ok(())
    /// # }
    /// ```
    #[cfg(feature = "arrow-flight")]
    #[instrument(level = "debug", skip_all)]
    pub async fn recreate_arrow_stream(
        &self,
        stream: &ZerobusArrowStream,
    ) -> ZerobusResult<ZerobusArrowStream> {
        let source = ArrowRecreateSource::capture(stream)?;
        let batches = stream.get_unacked_batches().await?;
        self.recreate_arrow_stream_from_source(source, batches)
            .await
    }

    #[cfg(feature = "arrow-flight")]
    pub(crate) async fn recreate_arrow_stream_from_source(
        &self,
        source: ArrowRecreateSource,
        batches: Vec<crate::RecordBatch>,
    ) -> ZerobusResult<ZerobusArrowStream> {
        let claim = source.claim;
        let new_stream = ZerobusArrowStream::new(
            &self.zerobus_endpoint,
            Arc::clone(&self.tls_config),
            self.connector_factory.clone(),
            source.table_properties,
            source.headers_provider,
            source.options,
            Arc::clone(&self.sdk_identifier),
            source.stats_exporter,
        )
        .await;

        match new_stream {
            Ok(new_stream) => {
                info!(
                    table_name = %new_stream.table_name(),
                    "Successfully recreated Arrow Flight stream"
                );

                for batch in batches {
                    if let Err(enqueue_error) = new_stream.ingest_batch(batch).await {
                        // Same guard as the gRPC path: a replay that races the replacement's
                        // failure fails with its own enqueue error, so terminal_error()
                        // surfaces the real (possibly terminal) cause instead.
                        return Err(new_stream.terminal_error().await.unwrap_or(enqueue_error));
                    }
                }

                // Only now: a failed or dropped replay leaves the batches in the source.
                claim.complete();
                Ok(new_stream)
            }
            Err(e) => {
                error!("Arrow Flight stream recreation failed: {}", e);
                Err(e)
            }
        }
    }

    /// Returns a dedicated channel source or the SDK's shared one, according to
    /// the SDK's `connection_per_stream` setting.
    ///
    /// The stream's supervisor opens the channel inside its retry loop, so a
    /// retryable setup error on the first open is retried like any other attempt.
    pub(crate) fn stream_channel_source(&self) -> Arc<GrpcChannelSource> {
        if self.connection_per_stream {
            Arc::new(self.new_grpc_channel_source())
        } else {
            Arc::clone(
                self.shared_stream_channel
                    .get_or_init(|| Arc::new(self.new_grpc_channel_source())),
            )
        }
    }

    /// Returns the channel source shared by every unary client of this SDK,
    /// creating it on first use.
    ///
    /// Its channels send HTTP/2 keepalive PINGs only while a call is in flight,
    /// so a connection that died silently between sparse calls is detected and
    /// closed during the next call, and its retry opens a new connection.
    pub(crate) fn unary_channel_source(&self) -> Arc<GrpcChannelSource> {
        Arc::clone(self.unary_channel.get_or_init(|| {
            Arc::new(
                self.new_grpc_channel_source()
                    .with_keepalive(self.unary_keepalive.0, self.unary_keepalive.1),
            )
        }))
    }

    fn new_grpc_channel_source(&self) -> GrpcChannelSource {
        GrpcChannelSource::new(
            self.zerobus_endpoint.clone(),
            Arc::clone(&self.sdk_identifier),
            Arc::clone(&self.tls_config),
            self.connector_factory.clone(),
        )
    }
}

#[cfg(feature = "test-hooks")]
impl ZerobusSdk {
    /// Test-only hook: the `user-agent` value this SDK's gRPC channels send.
    #[doc(hidden)]
    pub fn test_user_agent(&self) -> &str {
        &self.sdk_identifier
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_sdk(connection_per_stream: bool) -> ZerobusSdk {
        ZerobusSdk::new_with_config(
            "http://localhost:1234".to_string(),
            "http://localhost:5678".to_string(),
            "test-workspace".to_string(),
            Arc::new(crate::tls_config::SecureTlsConfig::new()),
            None,
            Arc::from(crate::DEFAULT_SDK_IDENTIFIER),
            true,
            crate::token_cache::DEFAULT_REFRESH_BUFFER,
            connection_per_stream,
        )
    }

    #[tokio::test]
    async fn unary_channel_is_created_once_and_never_shared_with_streams() {
        for connection_per_stream in [true, false] {
            let sdk = test_sdk(connection_per_stream);
            let first = sdk.unary_channel_source();
            first.client().await.unwrap();
            let second = sdk.unary_channel_source();

            assert!(Arc::ptr_eq(&first, &second));
            assert!(sdk.shared_stream_channel.get().is_none());
        }
    }

    struct NoHeaders;

    #[async_trait::async_trait]
    impl crate::HeadersProvider for NoHeaders {
        async fn get_headers(
            &self,
        ) -> ZerobusResult<std::collections::HashMap<&'static str, String>> {
            Ok(std::collections::HashMap::new())
        }
    }

    fn invalid_argument<T>(result: ZerobusResult<T>) -> String {
        match result {
            Err(crate::ZerobusError::InvalidArgument(message)) => message,
            Err(other) => panic!("expected InvalidArgument, got {other}"),
            Ok(_) => panic!("expected InvalidArgument, got a stream"),
        }
    }

    /// Recreate opens its stream from the source's options without a builder,
    /// so the stream constructor rejects a zero limit itself, before it connects.
    #[tokio::test]
    async fn stream_constructor_rejects_zero_limits() {
        let sdk = test_sdk(true);
        for (name, options) in [
            (
                "server_lack_of_ack_timeout_ms",
                crate::StreamConfigurationOptions {
                    server_lack_of_ack_timeout_ms: 0,
                    ..Default::default()
                },
            ),
            (
                "max_ingest_payload_bytes",
                crate::StreamConfigurationOptions {
                    max_ingest_payload_bytes: 0,
                    ..Default::default()
                },
            ),
        ] {
            let table_properties = crate::TableProperties {
                table_name: "catalog.schema.table".to_string(),
                descriptor_proto: None,
                message_descriptor: None,
                #[cfg(feature = "avro")]
                avro_schema: None,
            };
            let result = ZerobusStream::new_stream(
                sdk.stream_channel_source(),
                table_properties,
                Arc::new(NoHeaders),
                options,
            )
            .await;
            assert_eq!(
                invalid_argument(result),
                format!("{name} must be greater than 0")
            );
        }
    }

    #[cfg(feature = "arrow-flight")]
    #[tokio::test]
    async fn arrow_stream_constructor_rejects_a_zero_ack_timeout() {
        let options = crate::ArrowStreamConfigurationOptions {
            server_lack_of_ack_timeout_ms: 0,
            ..Default::default()
        };
        let result = ZerobusArrowStream::new(
            "http://localhost:1234",
            Arc::new(crate::tls_config::SecureTlsConfig::new()),
            None,
            crate::stream::ArrowTableProperties {
                table_name: "catalog.schema.table".to_string(),
                schema: Arc::new(crate::ArrowSchema::empty()),
            },
            Arc::new(NoHeaders),
            options,
            Arc::from(crate::DEFAULT_SDK_IDENTIFIER),
            None,
        )
        .await;
        assert_eq!(
            invalid_argument(result),
            "server_lack_of_ack_timeout_ms must be greater than 0"
        );
    }
}
