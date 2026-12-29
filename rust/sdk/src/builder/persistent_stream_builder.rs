//! Fluent builder for creating or resuming persistent (Eos) streams.
//!
//! Reached via [`ZerobusSdk::persistent_stream_builder`](crate::ZerobusSdk::persistent_stream_builder).
//! It reuses the ephemeral [`StreamBuilder`] for configuration — table, auth,
//! format, and the gRPC tuning knobs — and adds two terminals that open a
//! persistent stream:
//!
//! - [`build`](PersistentStreamBuilder::build) opens a brand-new persistent
//!   stream; the server mints its durable identity. Its first record gets
//!   offset 0, or the offset set with
//!   [`offset_id_seed`](PersistentStreamBuilder::offset_id_seed).
//! - [`resume`](PersistentStreamBuilder::resume) reconnects to an existing one
//!   by `stream_id`, continuing offset generation past the committed offset.
//!
//! # Examples
//!
//! ```rust,ignore
//! // Create a new persistent stream.
//! let stream = sdk
//!     .persistent_stream_builder()
//!     .table("catalog.schema.events")
//!     .oauth("client-id", "client-secret")
//!     .json()
//!     .build()
//!     .await?;
//! let id = stream.stream_id().unwrap().to_string();
//!
//! // Later, after a restart, resume it by id.
//! let stream = sdk
//!     .persistent_stream_builder()
//!     .table("catalog.schema.events")
//!     .oauth("client-id", "client-secret")
//!     .json()
//!     .resume(id)
//!     .await?;
//! ```

use std::sync::Arc;

use crate::builder::stream_builder::GrpcStreamParts;
use crate::builder::StreamBuilder;
use crate::callbacks::AckCallback;
use crate::client_warnings::record_stream_creation;
use crate::headers_provider::HeadersProvider;
use crate::{OffsetId, PersistentStream, ZerobusError, ZerobusResult, ZerobusStream};

/// The largest offset the server lets a persistent stream start at.
const MAX_OFFSET_ID_SEED: OffsetId = 1 << 62;

/// A fluent builder for creating or resuming persistent (Eos) streams.
///
/// Beta: this API can change in a minor release. It is available behind the
/// `eos` feature.
///
/// The setters for the table, authentication, the JSON and compiled protobuf
/// formats, recovery, timeouts, backpressure, and callbacks delegate to
/// [`StreamBuilder`]. The terminals [`build`](Self::build) and
/// [`resume`](Self::resume) open the stream. Arrow, Avro, dynamic protobuf,
/// multiplexing, and federated authentication are not available on persistent
/// streams.
#[must_use = "a PersistentStreamBuilder does nothing until `.build()` or `.resume()` is called"]
pub struct PersistentStreamBuilder<'a> {
    inner: StreamBuilder<'a>,
    offset_id_seed: Option<OffsetId>,
}

#[allow(clippy::result_large_err)]
impl<'a> PersistentStreamBuilder<'a> {
    pub(crate) fn new(inner: StreamBuilder<'a>) -> Self {
        Self {
            inner,
            offset_id_seed: None,
        }
    }

    /// Set the fully-qualified Unity Catalog table name (e.g., `"catalog.schema.table"`).
    pub fn table(mut self, table_name: impl Into<String>) -> Self {
        self.inner = self.inner.table(table_name);
        self
    }

    /// Authenticate with OAuth client credentials.
    pub fn oauth(mut self, client_id: impl Into<String>, client_secret: impl Into<String>) -> Self {
        self.inner = self.inner.oauth(client_id, client_secret);
        self
    }

    /// Authenticate with a Databricks personal access token (PAT).
    ///
    /// **Private Preview:** PAT authentication for Zerobus requires server-side
    /// enablement. Available behind the `eos` and `pat-auth` features.
    ///
    /// Same as [`StreamBuilder::personal_access_token`]: the PAT needs the
    /// `zerobus` API scope, an empty or whitespace-only token is rejected, and of this,
    /// [`oauth`](Self::oauth), and [`headers_provider`](Self::headers_provider),
    /// the last call wins.
    #[cfg(feature = "pat-auth")]
    pub fn personal_access_token(mut self, token: impl Into<String>) -> Self {
        self.inner = self.inner.personal_access_token(token);
        self
    }

    /// Authenticate with a custom headers provider.
    pub fn headers_provider(mut self, provider: Arc<dyn HeadersProvider>) -> Self {
        self.inner = self.inner.headers_provider(provider);
        self
    }

    /// Use a no-op headers provider that sends no authentication credentials.
    ///
    /// Intended only for local testing. Available behind the `testing` feature.
    #[cfg(feature = "testing")]
    pub fn no_auth(mut self) -> Self {
        self.inner = self.inner.no_auth();
        self
    }

    /// Select JSON record format.
    pub fn json(mut self) -> Self {
        self.inner = self.inner.json();
        self
    }

    /// Select compiled protobuf record format.
    pub fn compiled_proto(mut self, descriptor: prost_types::DescriptorProto) -> Self {
        self.inner = self.inner.compiled_proto(descriptor);
        self
    }

    /// Enable or disable automatic stream recovery.
    ///
    /// With `false`, a stream that was lost is not reconnected. While
    /// [`create_retries`](Self::create_retries) is unset, `false` also means the first
    /// open (`build()` or `resume()`) makes a single attempt; an explicit
    /// `create_retries` applies either way.
    pub fn recovery(mut self, enabled: bool) -> Self {
        self.inner = self.inner.recovery(enabled);
        self
    }

    /// Set the timeout in milliseconds for each recovery attempt.
    pub fn recovery_timeout_ms(mut self, ms: u64) -> Self {
        self.inner = self.inner.recovery_timeout_ms(ms);
        self
    }

    /// Set the base backoff time in milliseconds between stream creation and
    /// recovery retries. Each wait is jittered; see
    /// [`StreamConfigurationOptions::recovery_backoff_ms`](crate::StreamConfigurationOptions::recovery_backoff_ms).
    pub fn recovery_backoff_ms(mut self, ms: u64) -> Self {
        self.inner = self.inner.recovery_backoff_ms(ms);
        self
    }

    /// Set the maximum number of recovery retry attempts.
    ///
    /// Reconnects after an established stream is lost use this value. The first open
    /// (`build()` or `resume()`) uses it too while
    /// [`create_retries`](Self::create_retries) is unset and
    /// [`recovery`](Self::recovery) is on.
    pub fn recovery_retries(mut self, n: u32) -> Self {
        self.inner = self.inner.recovery_retries(n);
        self
    }

    /// Set the maximum number of retries of the first open (`build()` or `resume()`).
    ///
    /// An explicit value retries the first open up to `n` times even when `recovery` is
    /// off. Reconnects after an established stream is lost still follow `recovery` and
    /// `recovery_retries`, so `recovery(false)` still means no reconnect. Unset, the
    /// first open uses `recovery_retries` when `recovery` is on and makes a single
    /// attempt when it is off. See
    /// [`StreamBuilder::create_retries`](crate::StreamBuilder::create_retries).
    ///
    /// A retry of `build()` is not idempotent. The create request carries no
    /// client-supplied id, so if the server creates the stream and its response is lost,
    /// the retry creates a second stream and the first one is never returned to the
    /// caller. A retry of `resume()` reuses the stream id and is safe. Use
    /// `create_retries(0)` to keep `build()` to one attempt; reconnects of an open
    /// stream resume by id and still follow `recovery_retries`.
    pub fn create_retries(mut self, n: u32) -> Self {
        self.inner = self.inner.create_retries(n);
        self
    }

    /// Set the timeout in milliseconds for server acknowledgement.
    ///
    /// Must be greater than 0: `build()` and `validate()` reject 0.
    pub fn server_lack_of_ack_timeout_ms(mut self, ms: u64) -> Self {
        self.inner = self.inner.server_lack_of_ack_timeout_ms(ms);
        self
    }

    /// Set the timeout in milliseconds for flush operations.
    pub fn flush_timeout_ms(mut self, ms: u64) -> Self {
        self.inner = self.inner.flush_timeout_ms(ms);
        self
    }

    /// Set the maximum number of in-flight requests.
    ///
    /// The minimum is 1. The maximum is 576,460,752,303,423,487 on 64-bit
    /// targets and lower on 32-bit targets. A value of 0 or above the maximum
    /// fails with a non-retryable error when the stream is built, and so does
    /// a value below the maximum whose memory cannot be reserved. On Linux,
    /// the OS can still kill the process later if it overcommits memory.
    pub fn max_inflight_requests(mut self, n: usize) -> Self {
        self.inner = self.inner.max_inflight_requests(n);
        self
    }

    /// Set the maximum total encoded record byte size allowed per ingest call.
    ///
    /// Must be greater than 0: `build()` and `validate()` reject 0.
    pub fn max_ingest_payload_bytes(mut self, bytes: usize) -> Self {
        self.inner = self.inner.max_ingest_payload_bytes(bytes);
        self
    }

    /// Set the acknowledgment callback.
    pub fn ack_callback(mut self, callback: Arc<dyn AckCallback>) -> Self {
        self.inner = self.inner.ack_callback(callback);
        self
    }

    /// Set the maximum wait time for callbacks after stream close.
    pub fn callback_max_wait_time_ms(mut self, ms: Option<u64>) -> Self {
        self.inner = self.inner.callback_max_wait_time_ms(ms);
        self
    }

    /// Set the offset of the first record of a new stream. Without it,
    /// [`build`](Self::build) starts at 0.
    ///
    /// Each `ingest_record_offset()` or `ingest_records_offset()` call takes the
    /// next offset from `seed` on, so offsets can follow a gap-free numbering the
    /// source already has. A seed above 0 makes
    /// [`resume_watermark`](PersistentStream::resume_watermark) `seed - 1`, as a
    /// [`resume`](Self::resume) before the first commit returns.
    ///
    /// `seed` must be from 0 to 2^62. Before connecting, `build()` and
    /// [`validate`](Self::validate) fail with [`ZerobusError::InvalidArgument`]
    /// for another value, and `resume()` for any value. The last call wins. A
    /// server without seed support ignores a seed above 0, and the stream then
    /// fails on its first record.
    pub fn offset_id_seed(mut self, seed: OffsetId) -> Self {
        self.offset_id_seed = Some(seed);
        self
    }

    /// Validate that the builder has all required fields configured.
    ///
    /// Returns `Ok(())` if table name, authentication, and format are set, the
    /// limits pass the [`StreamBuilder::validate`](crate::StreamBuilder::validate)
    /// checks, and an [`offset_id_seed`](Self::offset_id_seed), if set, is in
    /// range.
    pub fn validate(&self) -> ZerobusResult<()> {
        self.inner.validate()?;
        self.validate_offset_id_seed()
    }

    fn validate_offset_id_seed(&self) -> ZerobusResult<()> {
        match self.offset_id_seed {
            Some(seed) if !(0..=MAX_OFFSET_ID_SEED).contains(&seed) => {
                Err(ZerobusError::InvalidArgument(format!(
                    "offset_id_seed must be from 0 to 2^62, got {seed}"
                )))
            }
            _ => Ok(()),
        }
    }

    /// Build and open a new persistent (Eos) stream.
    ///
    /// The server mints a durable stream identity, available via
    /// [`PersistentStream::stream_id`]; persist it to reconnect later with
    /// [`resume`](Self::resume) and continue without rewriting committed records.
    ///
    /// Returns an error if table name, authentication, or format has not been set,
    /// if a limit fails the [`validate`](Self::validate) checks, or if an
    /// [`offset_id_seed`](Self::offset_id_seed) is outside 0 to 2^62.
    pub async fn build(self) -> ZerobusResult<PersistentStream> {
        self.validate_offset_id_seed()?;
        self.open(None).await
    }

    /// Resume an existing persistent (Eos) stream by its `stream_id`.
    ///
    /// Reconnects to the stream created earlier by [`build`](Self::build),
    /// continuing offset generation past the server's committed offset. The
    /// table and record format must match those the stream was created with.
    ///
    /// Returns an error if table name, authentication, or format has not been set,
    /// if a limit fails the [`validate`](Self::validate) checks, or if an
    /// [`offset_id_seed`](Self::offset_id_seed) is set.
    pub async fn resume(self, stream_id: impl Into<String>) -> ZerobusResult<PersistentStream> {
        if self.offset_id_seed.is_some() {
            return Err(ZerobusError::InvalidArgument(
                "offset_id_seed applies only to build(): a resumed stream continues after its \
                 committed offset"
                    .to_string(),
            ));
        }
        self.open(Some(stream_id.into())).await
    }

    async fn open(self, resume_stream_id: Option<String>) -> ZerobusResult<PersistentStream> {
        let offset_id_seed = self.offset_id_seed;
        let GrpcStreamParts {
            channel,
            table_properties,
            headers_provider,
            config,
        } = self.inner.prepare_grpc().await?;
        let stream = ZerobusStream::new_persistent_stream(
            channel,
            table_properties,
            headers_provider,
            config,
            resume_stream_id,
            offset_id_seed,
        )
        .await?;
        record_stream_creation(stream.table_properties.table_name.as_str());
        Ok(PersistentStream::new(stream))
    }
}

#[cfg(all(test, feature = "eos"))]
mod create_retries_tests {
    use crate::builder::stream_builder::tests::test_sdk;

    // The setter only forwards to `StreamBuilder`; this pins that the forwarded value
    // reaches the options the persistent open (build or resume) is made with.
    #[tokio::test]
    async fn create_retries_reaches_persistent_open_options() {
        let sdk = test_sdk();
        let builder = sdk
            .persistent_stream_builder()
            .table("t")
            .oauth("a", "b")
            .json()
            .recovery_retries(4)
            .create_retries(0);
        let parts = builder
            .inner
            .prepare_grpc()
            .await
            .expect("options are valid");
        assert_eq!(parts.config.create_retries, Some(0));
        assert_eq!(parts.config.effective_create_retries(), 0);
    }

    #[tokio::test]
    async fn create_retries_unset_persistent_open_uses_recovery_retries() {
        let sdk = test_sdk();
        let builder = sdk
            .persistent_stream_builder()
            .table("t")
            .oauth("a", "b")
            .json()
            .recovery_retries(2);
        let parts = builder
            .inner
            .prepare_grpc()
            .await
            .expect("options are valid");
        assert_eq!(parts.config.create_retries, None);
        assert_eq!(parts.config.effective_create_retries(), 2);
    }
}

#[cfg(test)]
mod offset_id_seed_tests {
    use crate::builder::stream_builder::tests::test_sdk;
    use crate::ZerobusError;

    fn assert_invalid_argument<T>(result: crate::ZerobusResult<T>, expected: &str) {
        match result {
            Err(ZerobusError::InvalidArgument(message)) => assert_eq!(message, expected),
            Err(other) => panic!("expected InvalidArgument, got {other:?}"),
            Ok(_) => panic!("expected InvalidArgument, got Ok"),
        }
    }

    #[tokio::test]
    async fn out_of_range_seed_rejected_before_connecting() {
        let sdk = test_sdk();
        for seed in [-1, i64::MIN, (1 << 62) + 1, i64::MAX] {
            let builder = || {
                sdk.persistent_stream_builder()
                    .table("t")
                    .oauth("a", "b")
                    .json()
                    .offset_id_seed(seed)
            };
            assert_invalid_argument(
                builder().validate(),
                &format!("offset_id_seed must be from 0 to 2^62, got {seed}"),
            );
            let result = sdk
                .persistent_stream_builder()
                .table("t")
                .oauth("a", "b")
                .json()
                .offset_id_seed(seed)
                .build()
                .await;
            assert_invalid_argument(
                result,
                &format!("offset_id_seed must be from 0 to 2^62, got {seed}"),
            );
        }
    }

    #[tokio::test]
    async fn resume_with_seed_rejected_before_connecting() {
        let sdk = test_sdk();
        for seed in [0, 7] {
            let result = sdk
                .persistent_stream_builder()
                .table("t")
                .oauth("a", "b")
                .json()
                .offset_id_seed(seed)
                .resume("stream-id")
                .await;
            assert_invalid_argument(
                result,
                "offset_id_seed applies only to build(): a resumed stream continues after its \
                 committed offset",
            );
        }
    }
}

#[cfg(all(test, feature = "pat-auth"))]
mod tests {
    use crate::builder::stream_builder::tests::test_sdk;
    use crate::ZerobusError;

    // The setter only forwards to `StreamBuilder`, whose tests cover validation and
    // last-call-wins; this pins that the forwarded token still reaches `validate()`.
    #[tokio::test]
    async fn empty_personal_access_token_rejected_before_connecting() {
        let sdk = test_sdk();
        for token in ["", " ", "\t\r\n"] {
            let result = sdk
                .persistent_stream_builder()
                .table("t")
                .personal_access_token(token)
                .json()
                .build()
                .await;
            assert!(
                matches!(&result, Err(ZerobusError::InvalidArgument(message))
                    if message == "personal access token must not be empty"),
                "{token:?}: {:?}",
                result.err()
            );
        }
    }
}
