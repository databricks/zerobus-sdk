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

#[cfg(all(
    feature = "internal-arrow-shared-close",
    feature = "internal-arrow-c-data"
))]
thread_local! {
    static IN_RECREATE_HEADERS: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

#[cfg(all(
    feature = "internal-arrow-shared-close",
    feature = "internal-arrow-c-data"
))]
struct RecreateHeadersScope;

#[cfg(all(
    feature = "internal-arrow-shared-close",
    feature = "internal-arrow-c-data"
))]
impl RecreateHeadersScope {
    fn enter() -> Self {
        IN_RECREATE_HEADERS.with(|flag| flag.set(true));
        Self
    }
}

#[cfg(all(
    feature = "internal-arrow-shared-close",
    feature = "internal-arrow-c-data"
))]
impl Drop for RecreateHeadersScope {
    fn drop(&mut self) {
        IN_RECREATE_HEADERS.with(|flag| flag.set(false));
    }
}

// A foreign headers callback can block; its owner must outlive a cancelled create.
#[cfg(all(
    feature = "internal-arrow-shared-close",
    feature = "internal-arrow-c-data"
))]
struct RecreateHeadersProvider(Arc<dyn crate::HeadersProvider>);

#[cfg(all(
    feature = "internal-arrow-shared-close",
    feature = "internal-arrow-c-data"
))]
#[async_trait::async_trait]
impl crate::HeadersProvider for RecreateHeadersProvider {
    async fn get_headers(&self) -> ZerobusResult<std::collections::HashMap<&'static str, String>> {
        if IN_RECREATE_HEADERS.with(std::cell::Cell::get) {
            return self.0.get_headers().await;
        }
        let provider = Arc::clone(&self.0);
        tokio::task::spawn_blocking(move || {
            let _scope = RecreateHeadersScope::enter();
            tokio::runtime::Handle::current().block_on(provider.get_headers())
        })
        .await
        .map_err(|error| {
            crate::ZerobusError::InvalidArgument(format!("Headers provider task failed: {error}"))
        })?
    }

    async fn invalidate(&self) {
        if IN_RECREATE_HEADERS.with(std::cell::Cell::get) {
            self.0.invalidate().await;
            return;
        }
        let provider = Arc::clone(&self.0);
        let _ = tokio::task::spawn_blocking(move || {
            let _scope = RecreateHeadersScope::enter();
            tokio::runtime::Handle::current().block_on(provider.invalidate())
        })
        .await;
    }

    fn can_refresh(&self) -> bool {
        self.0.can_refresh()
    }
}

#[cfg(all(
    feature = "internal-arrow-shared-close",
    feature = "internal-arrow-c-data"
))]
async fn wait_for_recreate_cancel(cancel: &mut tokio::sync::watch::Receiver<bool>) {
    if !*cancel.borrow_and_update() {
        let _ = cancel.changed().await;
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
    /// Final value sent as the HTTP `user-agent` header on every request.
    /// Either `"zerobus-sdk-rs/<version>"` or `"zerobus-sdk-rs/<version> <application_name>"`.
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
    /// In development: this API can change. It is available behind the `eos`
    /// feature.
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
    /// caller-supplied `application_name` or override.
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
    /// # Errors
    ///
    /// Returns any errors from stream creation or re-ingestion.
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
    /// # Errors
    ///
    /// * `InvalidStateError` - If the source stream is still active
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
        let batches = stream.get_unacked_batches().await?;

        let new_stream = ZerobusArrowStream::new(
            &self.zerobus_endpoint,
            Arc::clone(&self.tls_config),
            self.connector_factory.clone(),
            stream.table_properties.clone(),
            stream.headers_provider(),
            stream.options().clone(),
            Arc::clone(&self.sdk_identifier),
            stream.stats_exporter(),
        )
        .await;

        match new_stream {
            Ok(new_stream) => {
                info!(
                    table_name = %new_stream.table_name(),
                    "Successfully recreated Arrow Flight stream"
                );

                #[cfg(feature = "internal-arrow-c-data")]
                if stream.has_ingested_c_data() {
                    new_stream.mark_c_data_ingested();
                }
                for batch in batches {
                    if let Err(enqueue_error) = new_stream.ingest_batch(batch).await {
                        // Capture the terminal cause before teardown releases the C Data owners.
                        let error = new_stream.terminal_error().await.unwrap_or(enqueue_error);
                        #[cfg(feature = "internal-arrow-c-data")]
                        if new_stream.has_ingested_c_data() {
                            new_stream.abort_and_wait().await;
                        }
                        return Err(error);
                    }
                }

                Ok(new_stream)
            }
            Err(e) => {
                error!("Arrow Flight stream recreation failed: {}", e);
                Err(e)
            }
        }
    }

    #[cfg(all(
        feature = "internal-arrow-shared-close",
        feature = "internal-arrow-c-data"
    ))]
    pub(crate) async fn recreate_arrow_stream_cancellable(
        &self,
        stream: &ZerobusArrowStream,
        mut cancel: tokio::sync::watch::Receiver<bool>,
    ) -> Result<ZerobusArrowStream, crate::internal::ArrowRecreateError> {
        use crate::internal::ArrowRecreateError::{Cancelled, Failed};
        if *cancel.borrow() {
            return Err(Cancelled);
        }
        if !stream.is_closed() {
            return Err(Failed(crate::ZerobusError::InvalidStateError(
                "Cannot get unacked batches from an active stream. Stream must be closed first."
                    .to_string(),
            )));
        }
        let provider: Arc<dyn crate::HeadersProvider> =
            Arc::new(RecreateHeadersProvider(stream.headers_provider()));
        let create = ZerobusArrowStream::new(
            &self.zerobus_endpoint,
            Arc::clone(&self.tls_config),
            self.connector_factory.clone(),
            stream.table_properties.clone(),
            provider,
            stream.options().clone(),
            Arc::clone(&self.sdk_identifier),
            stream.stats_exporter(),
        );
        let new_stream = tokio::select! {
            biased;
            _ = wait_for_recreate_cancel(&mut cancel) => return Err(Cancelled),
            result = create => result.map_err(Failed)?,
        };
        if stream.has_ingested_c_data() {
            new_stream.mark_c_data_ingested();
        }
        #[cfg(feature = "test-hooks")]
        stream.transfer_recreate_ingest_barrier(&new_stream).await;
        let batches = tokio::select! {
            biased;
            _ = wait_for_recreate_cancel(&mut cancel) => {
                new_stream.abort_and_wait().await;
                return Err(Cancelled);
            },
            result = stream.get_unacked_batches() => match result {
                Ok(batches) => batches,
                Err(error) => {
                    new_stream.abort_and_wait().await;
                    return Err(Failed(error));
                }
            },
        };
        let mut batches = batches.into_iter();
        while let Some(batch) = batches.next() {
            let outcome = tokio::select! {
                biased;
                _ = wait_for_recreate_cancel(&mut cancel) => Err(Cancelled),
                result = new_stream.ingest_batch(batch) => result.map(|_| ()).map_err(Failed),
            };
            if let Err(error) = outcome {
                drop(batches);
                let error = match error {
                    Failed(cause) => Failed(new_stream.terminal_error().await.unwrap_or(cause)),
                    Cancelled => Cancelled,
                };
                new_stream.abort_and_wait().await;
                return Err(error);
            }
            #[cfg(feature = "test-hooks")]
            if stream.take_replay_failure_for_test() {
                new_stream.replace_batch_sender_with_closed_channel().await;
            }
        }
        if *cancel.borrow() {
            new_stream.abort_and_wait().await;
            return Err(Cancelled);
        }
        Ok(new_stream)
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
}
