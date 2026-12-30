//! Fluent builder for unary ingestion clients.
//!
//! Reached via [`ZerobusSdk::unary_client_builder`](crate::ZerobusSdk::unary_client_builder).
//! Like [`StreamBuilder`](super::StreamBuilder), it wraps a
//! [`ClientBuilderCore`], which holds the table, auth, format, retry, and
//! payload-limit settings. It offers only the setters that apply to a unary
//! call.
//!
//! # Examples
//!
//! ```rust,ignore
//! let client = sdk
//!     .unary_client_builder()
//!     .table("catalog.schema.events")
//!     .oauth("client-id", "client-secret")
//!     .json()
//!     .build()
//!     .await?;
//! ```

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use super::client_builder_core::{ClientBuilderCore, FormatConfig};
use crate::grpc_channel::base_endpoint;
use crate::headers_provider::{HeadersProvider, IdpTokenSupplier};
use crate::unary_client::UnaryOptions;
use crate::{UnaryClient, ZerobusError, ZerobusResult, ZerobusSdk};

/// A fluent builder for a unary ingestion client.
///
/// Configures a client bound to one table. The setters have the same names
/// and defaults as the matching [`StreamBuilder`](crate::StreamBuilder)
/// setters; settings that only apply to streams are not offered. The builder
/// checks at `build()` time that table name, authentication, and format have
/// been configured. Use [`validate`](Self::validate) to check the builder
/// state without building the client.
#[must_use = "a UnaryClientBuilder does nothing until `.build()` is called"]
pub struct UnaryClientBuilder<'a> {
    core: ClientBuilderCore<'a>,
}

impl fmt::Debug for UnaryClientBuilder<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("UnaryClientBuilder")
            .field("table_name", &self.core.table_name)
            .field("auth", &self.core.auth_kind())
            .field("format", &self.core.format_kind())
            .finish_non_exhaustive()
    }
}

#[allow(clippy::result_large_err)]
impl<'a> UnaryClientBuilder<'a> {
    pub(crate) fn new(sdk: &'a ZerobusSdk) -> Self {
        Self {
            core: ClientBuilderCore::new(sdk),
        }
    }

    /// Set the fully-qualified Unity Catalog table name (e.g., `"catalog.schema.table"`).
    pub fn table(mut self, table_name: impl Into<String>) -> Self {
        self.core.table_name = table_name.into();
        self
    }

    /// Authenticate with OAuth client credentials.
    pub fn oauth(mut self, client_id: impl Into<String>, client_secret: impl Into<String>) -> Self {
        self.core.set_oauth(client_id.into(), client_secret.into());
        self
    }

    /// Authenticate with external-IdP federation (RFC 8693).
    ///
    /// `client_id`: `None` for account-level federation; a Databricks service
    /// principal id for workload identity federation (accepts `None`, a
    /// `String`, or `Some(..)`).
    ///
    /// The shared token cache is partitioned automatically so distinct
    /// identities used from one SDK instance never serve each other's token:
    /// workload keys by `client_id`, and account-level keys by the
    /// `idp_token_supplier`'s stable identity. Clone one supplier across streams
    /// and unary clients to share its cached token; pass a distinct supplier to
    /// isolate.
    pub fn federated_auth(
        mut self,
        idp_token_supplier: IdpTokenSupplier,
        client_id: impl Into<Option<String>>,
    ) -> Self {
        self.core
            .set_federated_auth(idp_token_supplier, client_id.into());
        self
    }

    /// Authenticate with a Databricks personal access token (PAT).
    ///
    /// **Private Preview:** PAT authentication for Zerobus requires server-side
    /// enablement. Available behind the `pat-auth` feature.
    ///
    /// The PAT must be created with the `zerobus` API scope in the workspace that
    /// the Zerobus endpoint belongs to. The SDK sends it as a bearer token and
    /// cannot refresh it: once it expires or is revoked, every call fails with an
    /// authentication error. An empty or whitespace-only token is rejected by
    /// [`validate`](Self::validate) and [`build`](Self::build). The SDK does not
    /// trim the token.
    ///
    /// Because the token cannot be refreshed, an authentication rejection is not
    /// retried, unlike the one-shot refresh retry OAuth credentials get.
    ///
    /// Of this, [`oauth`](Self::oauth), [`federated_auth`](Self::federated_auth),
    /// and [`headers_provider`](Self::headers_provider), the last call wins.
    #[cfg(feature = "pat-auth")]
    pub fn personal_access_token(mut self, token: impl Into<String>) -> Self {
        self.core.set_personal_access_token(token.into());
        self
    }

    /// Authenticate with a custom headers provider.
    ///
    /// The client calls the provider before every call attempt, while a stream
    /// calls it only when the stream is opened or recovered. It should be cheap
    /// or cache its result. The built-in OAuth and federated providers cache
    /// tokens.
    pub fn headers_provider(mut self, provider: Arc<dyn HeadersProvider>) -> Self {
        self.core.set_headers_provider(provider);
        self
    }

    /// Use a no-op headers provider that sends no authentication credentials.
    ///
    /// Intended only for local testing against a Zerobus endpoint that does not
    /// enforce authentication. Available behind the `testing` feature flag.
    #[cfg(feature = "testing")]
    pub fn no_auth(mut self) -> Self {
        self.core.set_no_auth();
        self
    }

    /// Select JSON records, sent as one JSON array: `[r0,r1,...]`.
    ///
    /// Unary calls support only JSON.
    pub fn json(mut self) -> Self {
        self.core.format = Some(FormatConfig::Json);
        self
    }

    /// Enable or disable automatic retries of a failed call.
    ///
    /// With retries on, a call that failed with a retryable error is sent
    /// again, so a batch may be written more than once (at-least-once). With
    /// retries off, a batch is never sent twice.
    pub fn recovery(mut self, enabled: bool) -> Self {
        self.core.recovery = enabled;
        self
    }

    /// Set the base backoff time in milliseconds between retries of a failed call.
    /// Each wait is this value plus random jitter of up to the same amount. A longer
    /// server RetryInfo delay, or a token endpoint's `Retry-After` after a 408 or 429
    /// (honored up to 60 s), takes the place of this value in both.
    pub fn recovery_backoff_ms(mut self, ms: u64) -> Self {
        self.core.recovery_backoff_ms = ms;
        self
    }

    /// Set the maximum number of retries of a failed call.
    pub fn recovery_retries(mut self, n: u32) -> Self {
        self.core.recovery_retries = n;
        self
    }

    /// Set the timeout in milliseconds for each call attempt, from getting the
    /// headers until the server confirms the batch is durable.
    ///
    /// Must be greater than 0: `build()` and `validate()` reject 0.
    pub fn server_lack_of_ack_timeout_ms(mut self, ms: u64) -> Self {
        self.core.server_lack_of_ack_timeout_ms = ms;
        self
    }

    /// Set the maximum request body size in bytes allowed per call, including
    /// the brackets and commas. Calls exceeding this limit fail fast with
    /// [`ZerobusError::InvalidArgument`] before any network I/O.
    ///
    /// Defaults to slightly below the 10 MiB server limit. Must be greater
    /// than 0: `build()` and `validate()` reject 0.
    pub fn max_ingest_payload_bytes(mut self, bytes: usize) -> Self {
        self.core.max_ingest_payload_bytes = bytes;
        self
    }

    /// Validate the builder configuration without building the client.
    ///
    /// Checks that table name, authentication, and format have been set, in
    /// that order, like [`StreamBuilder::validate`](crate::StreamBuilder::validate),
    /// then that `server_lack_of_ack_timeout_ms` and `max_ingest_payload_bytes`
    /// are above 0. Performs no network I/O.
    pub fn validate(&self) -> ZerobusResult<()> {
        self.core.validate_target()?;
        if self.core.format.is_none() {
            return Err(ZerobusError::InvalidArgument(
                "record format is required: call .json()".into(),
            ));
        }
        self.core.validate_limits(true)
    }

    /// Build the client.
    ///
    /// Validates the configuration like [`validate`](Self::validate), resolves
    /// the authentication into a headers provider, and checks the endpoint. It
    /// sends nothing: the SDK's shared unary connection opens on the first
    /// call. An endpoint that can't be parsed fails here with
    /// `InvalidZerobusEndpointError`.
    pub async fn build(self) -> ZerobusResult<UnaryClient> {
        self.validate()?;

        let core = self.core;
        // A unary call has one timeout per attempt, so a proactive token
        // refresh gets half of it, as a stream's refresh gets half of its
        // recovery timeout.
        let refresh_timeout = Duration::from_millis(core.server_lack_of_ack_timeout_ms) / 2;
        let headers_provider_factory = core.headers_provider_factory(refresh_timeout)?;
        // The channel itself opens inside the first attempt, so a TLS read that
        // fails mid-rotation is retried there, as on streams.
        base_endpoint(&core.sdk.zerobus_endpoint, &core.sdk.sdk_identifier)?;

        Ok(UnaryClient::new(
            core.sdk.unary_channel_source(),
            core.table_name,
            headers_provider_factory,
            UnaryOptions {
                recovery: core.recovery,
                recovery_retries: core.recovery_retries,
                recovery_backoff_ms: core.recovery_backoff_ms,
                server_lack_of_ack_timeout_ms: core.server_lack_of_ack_timeout_ms,
                max_ingest_payload_bytes: core.max_ingest_payload_bytes,
            },
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_sdk() -> ZerobusSdk {
        sdk_for("http://localhost:1234")
    }

    fn sdk_for(endpoint: &str) -> ZerobusSdk {
        ZerobusSdk::new_with_config(
            endpoint.to_string(),
            "http://localhost:5678".to_string(),
            "test-workspace".to_string(),
            Arc::new(crate::tls_config::SecureTlsConfig::new()),
            None,
            Arc::from(crate::DEFAULT_SDK_IDENTIFIER),
            true,
            crate::token_cache::DEFAULT_REFRESH_BUFFER,
            true,
        )
    }

    fn invalid_argument(result: ZerobusResult<()>) -> String {
        match result {
            Err(ZerobusError::InvalidArgument(msg)) => msg,
            other => panic!("expected InvalidArgument, got {other:?}"),
        }
    }

    #[test]
    fn validate_accepts_complete_configuration() {
        let sdk = test_sdk();
        let builder = sdk.unary_client_builder().table("t").oauth("a", "b").json();
        assert!(builder.validate().is_ok());
    }

    #[tokio::test]
    async fn rejects_zero_ack_timeout_and_payload_limit() {
        let sdk = test_sdk();
        let builder = || sdk.unary_client_builder().table("t").oauth("a", "b").json();
        for (builder, name) in [
            (
                builder().server_lack_of_ack_timeout_ms(0),
                "server_lack_of_ack_timeout_ms",
            ),
            (
                builder().max_ingest_payload_bytes(0),
                "max_ingest_payload_bytes",
            ),
        ] {
            let expected = format!("{name} must be greater than 0");
            assert_eq!(invalid_argument(builder.validate()), expected);
            let Err(error) = builder.build().await else {
                panic!("{name}: expected an error");
            };
            assert!(!error.is_retryable(), "{name}");
            assert_eq!(invalid_argument(Err(error)), expected);
        }
    }

    #[test]
    fn validate_reports_table_then_auth_then_format() {
        let sdk = test_sdk();

        let msg = invalid_argument(sdk.unary_client_builder().validate());
        assert!(msg.contains(".table()"), "{msg}");

        // Wrappers surface this text verbatim. It is the stream builders' text,
        // pinned per feature set by the stream builder tests.
        let msg = invalid_argument(sdk.unary_client_builder().table("t").json().validate());
        assert_eq!(
            msg,
            crate::builder::client_builder_core::missing_auth_error()
        );
        if cfg!(feature = "pat-auth") {
            assert!(msg.contains(".personal_access_token()"), "{msg}");
        }

        let msg = invalid_argument(
            sdk.unary_client_builder()
                .table("t")
                .oauth("a", "b")
                .validate(),
        );
        assert_eq!(msg, "record format is required: call .json()");
    }

    #[tokio::test]
    async fn build_validates_first_and_sends_nothing() {
        let sdk = test_sdk();
        let error = sdk
            .unary_client_builder()
            .table("t")
            .oauth("a", "b")
            .build()
            .await
            .unwrap_err();
        assert!(
            matches!(&error, ZerobusError::InvalidArgument(msg) if msg == "record format is required: call .json()"),
            "{error:?}"
        );

        // Nothing listens on the test endpoint; build() succeeds because the
        // connection opens only on the first call.
        let client = sdk
            .unary_client_builder()
            .table("catalog.schema.table")
            .oauth("a", "b")
            .json()
            .build()
            .await
            .unwrap();
        assert!(format!("{client:?}").contains("catalog.schema.table"));
    }

    #[tokio::test]
    async fn build_reports_an_unparsable_endpoint_as_not_retryable() {
        let sdk = sdk_for("https://bad host.example.com");
        let build = sdk
            .unary_client_builder()
            .table("t")
            .oauth("a", "b")
            .json()
            .build();
        let error = tokio::time::timeout(Duration::from_secs(10), build)
            .await
            .expect("build() must not retry")
            .unwrap_err();

        assert!(
            matches!(error, ZerobusError::InvalidZerobusEndpointError(_)),
            "{error:?}"
        );
        assert!(!error.is_retryable());
        assert!(
            error.to_string().contains("bad host.example.com"),
            "{error}"
        );
    }

    #[test]
    fn debug_shows_kinds_without_secrets() {
        let sdk = test_sdk();
        let builder = sdk
            .unary_client_builder()
            .table("t")
            .oauth("id", "super-secret")
            .json();
        let debug = format!("{builder:?}");
        assert!(debug.contains("OAuth") && debug.contains("Json"), "{debug}");
        assert!(!debug.contains("super-secret"), "{debug}");
    }

    #[cfg(feature = "pat-auth")]
    const TEST_PAT: &str = "dapi-test-secret";

    #[cfg(feature = "pat-auth")]
    #[tokio::test]
    async fn personal_access_token_last_auth_call_wins() {
        let sdk = test_sdk();
        let builder = || sdk.unary_client_builder().table("t").json();

        let pat_last = builder()
            .oauth("cid", "csec")
            .personal_access_token(TEST_PAT);
        assert_eq!(pat_last.core.auth_kind(), "PersonalAccessToken");
        assert_eq!(
            pat_last
                .core
                .resolve_headers_provider(Duration::from_secs(1))
                .unwrap()
                .get_headers()
                .await
                .unwrap()
                .get("authorization")
                .unwrap(),
            &format!("Bearer {TEST_PAT}")
        );

        let oauth_last = builder()
            .personal_access_token(TEST_PAT)
            .oauth("cid", "csec");
        assert_eq!(oauth_last.core.auth_kind(), "OAuth");
    }

    #[cfg(feature = "pat-auth")]
    #[tokio::test]
    async fn empty_personal_access_token_is_rejected() {
        let sdk = test_sdk();
        for token in ["", " ", "\t\r\n"] {
            let builder = || {
                sdk.unary_client_builder()
                    .table("t")
                    .personal_access_token(token)
                    .json()
            };

            assert_eq!(
                invalid_argument(builder().validate()),
                "personal access token must not be empty",
                "{token:?}"
            );
            let error = builder().build().await.unwrap_err();
            assert!(!error.is_retryable(), "{token:?}");
            assert_eq!(
                invalid_argument(Err(error)),
                "personal access token must not be empty",
                "{token:?}"
            );
        }
    }

    #[cfg(feature = "pat-auth")]
    #[test]
    fn debug_does_not_expose_personal_access_token() {
        let sdk = test_sdk();
        let builder = sdk
            .unary_client_builder()
            .table("t")
            .personal_access_token(TEST_PAT)
            .json();

        let debug = format!("{builder:?}");

        assert!(debug.contains("PersonalAccessToken"), "{debug}");
        assert!(!debug.contains(TEST_PAT), "{debug}");
    }
}
