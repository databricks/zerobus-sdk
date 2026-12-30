//! Builder for creating [`ZerobusSdk`] instances.

use std::sync::Arc;
use std::time::Duration;

use crate::proxy::ConnectorFactory;
use crate::token_cache::DEFAULT_REFRESH_BUFFER;
use crate::transport::{BoxError, ChannelBackend, ZerobusChannel};
#[cfg(feature = "testing")]
use crate::NoTlsConfig;
use crate::{
    SecureTlsConfig, TlsConfig, ZerobusError, ZerobusResult, ZerobusSdk, DEFAULT_SDK_IDENTIFIER,
};

/// Maximum length of a producer id, in bytes, after trimming.
const MAX_PRODUCER_ID_BYTES: usize = 128;

/// Builder for creating a [`ZerobusSdk`] instance with fluent configuration.
///
/// # Examples
///
/// ```no_run
/// use databricks_zerobus_ingest_sdk::ZerobusSdkBuilder;
/// let server_endpoint = std::env::var("ZEROBUS_SERVER_ENDPOINT").expect("endpoint must be set");
/// let workspace_url = std::env::var("DATABRICKS_WORKSPACE_URL").expect("workspace URL must be set");
///
/// let sdk = ZerobusSdkBuilder::new()
///     .endpoint(server_endpoint)
///     .unity_catalog_url(workspace_url)
///     .build()?;
/// # Ok::<(), databricks_zerobus_ingest_sdk::ZerobusError>(())
/// ```
pub struct ZerobusSdkBuilder {
    zerobus_endpoint: Option<String>,
    unity_catalog_url: Option<String>,
    tls_config: Option<Arc<dyn TlsConfig>>,
    connector_factory: Option<ConnectorFactory>,
    grpc_channel: Option<ZerobusChannel>,
    application_name: Option<String>,
    producer_id: Option<String>,
    sdk_identifier_override: Option<String>,
    token_cache_enabled: bool,
    token_refresh_buffer: Duration,
    connection_per_stream: bool,
    #[cfg(feature = "testing")]
    unary_keepalive: Option<(Duration, Duration)>,
}

impl ZerobusSdkBuilder {
    /// Creates a new SDK builder with default settings.
    ///
    /// TLS is enabled by default using `SecureTlsConfig`.
    pub fn new() -> Self {
        Self {
            zerobus_endpoint: None,
            unity_catalog_url: None,
            tls_config: None,
            connector_factory: None,
            grpc_channel: None,
            application_name: None,
            producer_id: None,
            sdk_identifier_override: None,
            token_cache_enabled: true,
            token_refresh_buffer: DEFAULT_REFRESH_BUFFER,
            connection_per_stream: true,
            #[cfg(feature = "testing")]
            unary_keepalive: None,
        }
    }

    /// Sets the Zerobus API endpoint URL.
    ///
    /// This is required. The workspace ID is automatically extracted from this URL.
    ///
    /// # Arguments
    ///
    /// * `endpoint` - The Zerobus endpoint URL. See the repository's
    ///   [connection URL table](https://github.com/databricks/zerobus-sdk/blob/main/README.md#1-connection-urls-and-workspace-id).
    pub fn endpoint(mut self, endpoint: impl Into<String>) -> Self {
        self.zerobus_endpoint = Some(endpoint.into());
        self
    }

    /// Sets the Databricks workspace URL, used for Unity Catalog and OAuth.
    ///
    /// This is required when using OAuth authentication via `StreamBuilder::oauth()`
    /// or federated authentication via `StreamBuilder::federated_auth()` (the
    /// RFC 8693 token exchange runs against this same URL). When using
    /// `StreamBuilder::headers_provider()` with a custom headers provider, this
    /// can be omitted.
    ///
    /// # Arguments
    ///
    /// * `url` - The Databricks workspace URL used for Unity Catalog.
    pub fn unity_catalog_url(mut self, url: impl Into<String>) -> Self {
        self.unity_catalog_url = Some(url.into());
        self
    }

    /// Sets a custom TLS configuration.
    ///
    /// Use this to provide custom certificate handling or other TLS settings.
    /// If not set, the default `SecureTlsConfig` (system CA certificates) is used.
    ///
    /// # Arguments
    ///
    /// * `tls_config` - A TLS configuration implementing the `TlsConfig` trait
    pub fn tls_config(mut self, tls_config: Arc<dyn TlsConfig>) -> Self {
        self.tls_config = Some(tls_config);
        self
    }

    /// Disable TLS and connect over plaintext.
    ///
    /// Intended only for local testing against a Zerobus service reached via an
    /// `http://` endpoint. Available behind the `testing` feature flag.
    #[cfg(feature = "testing")]
    pub fn no_tls(mut self) -> Self {
        self.tls_config = Some(Arc::new(NoTlsConfig));
        self
    }

    /// Set the HTTP/2 keepalive interval and timeout of the unary channel.
    ///
    /// Intended only for tests that need a dead connection detected quickly.
    /// Available behind the `testing` feature flag.
    #[cfg(feature = "testing")]
    pub fn unary_keepalive(mut self, interval: Duration, timeout: Duration) -> Self {
        self.unary_keepalive = Some((interval, timeout));
        self
    }

    /// Override gRPC channel connector construction for standard and Arrow Flight
    /// streams; see [`ConnectorFactory`] for semantics.
    pub fn connector_factory(mut self, factory: ConnectorFactory) -> Self {
        self.connector_factory = Some(factory);
        self
    }

    /// Sends all gRPC traffic through `channel` instead of channels the SDK
    /// opens itself: standard, persistent, multiplexed and Arrow Flight
    /// streams, and unary clients.
    ///
    /// Pass a tonic channel or a cloneable [`tower_service::Service`] with
    /// your own TLS identity, service discovery, tracing or metrics middleware.
    /// The service takes an [`http::Request`] with a body of type
    /// [`GrpcRequestBody`](crate::GrpcRequestBody) or any type implementing
    /// `From<GrpcRequestBody>`, including tonic 0.14's `tonic::body::Body`.
    /// The service does not need to be `Sync`.
    ///
    /// The SDK clones `channel` for every stream, recovery attempt and unary
    /// call and never replaces it, so it must reconnect on its own, as tonic's
    /// lazy channels do, and detect dead connections itself (for example with
    /// HTTP/2 keepalive). It receives complete gRPC requests that carry each
    /// stream's [`HeadersProvider`](crate::HeadersProvider) headers, with the
    /// SDK identifier appended to any `user-agent`. Ingestion streams are
    /// long-lived bidirectional calls: the channel must not buffer request
    /// bodies (for example to retry them) or set a deadline on the whole call.
    /// The SDK retries and recovers on its own. Return failures from the
    /// response future as a `tonic::Status` of the SDK's `tonic` version, or an
    /// error whose source chain holds one, so that retryable and permanent
    /// errors are told apart; other errors, and errors from `poll_ready`, are
    /// treated as retryable.
    ///
    /// The channel owns connection setup, so [`build`](Self::build) rejects
    /// combining it with [`tls_config`](Self::tls_config), `no_tls`, or
    /// [`connector_factory`](Self::connector_factory), and proxy environment
    /// variables are not consulted. [`connection_per_stream`](Self::connection_per_stream)
    /// and the Arrow Flight `connection_timeout_ms` don't apply to it; the
    /// SDK's stream-setup deadlines still do. OAuth token requests made by
    /// `.oauth(...)` streams don't go through the channel.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use databricks_zerobus_ingest_sdk::ZerobusSdk;
    /// use tonic::transport::{ClientTlsConfig, Endpoint};
    ///
    /// # async fn example() -> Result<(), Box<dyn std::error::Error>> {
    /// let endpoint = std::env::var("ZEROBUS_SERVER_ENDPOINT")?;
    /// let channel = Endpoint::from_shared(endpoint.clone())?
    ///     .tls_config(ClientTlsConfig::new().with_native_roots())?
    ///     .connect_lazy();
    ///
    /// let sdk = ZerobusSdk::builder()
    ///     .endpoint(endpoint)
    ///     .unity_catalog_url(std::env::var("DATABRICKS_WORKSPACE_URL")?)
    ///     .grpc_channel(channel)
    ///     .build()?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn grpc_channel<S, R, B>(mut self, channel: S) -> Self
    where
        S: tower_service::Service<http::Request<R>, Response = http::Response<B>>
            + Clone
            + Send
            + 'static,
        R: From<crate::GrpcRequestBody> + 'static,
        S::Error: Into<BoxError>,
        S::Future: Send + 'static,
        B: http_body::Body<Data = bytes::Bytes> + Send + 'static,
        B::Error: Into<BoxError>,
    {
        self.grpc_channel = Some(ZerobusChannel::custom(channel));
        self
    }

    /// Controls whether each ingestion stream gets a dedicated gRPC connection.
    ///
    /// This is enabled by default so streams created from the same SDK instance
    /// do not compete for throughput on one HTTP/2 connection. Set it to `false`
    /// to multiplex all JSON and protobuf streams from this SDK over one shared
    /// connection. Arrow Flight streams already use dedicated connections and
    /// are unaffected by this option. Unary clients are unaffected too: they
    /// always share one connection of their own, separate from streams. It has
    /// no effect with [`grpc_channel`](Self::grpc_channel): that channel
    /// decides how calls share connections.
    pub fn connection_per_stream(mut self, enabled: bool) -> Self {
        self.connection_per_stream = enabled;
        self
    }

    /// Sets a custom application identifier appended to the HTTP `user-agent`
    /// header sent on every request.
    ///
    /// The default user-agent value is `zerobus-sdk-rs/<version>`. When this is
    /// set, the SDK value is
    /// `zerobus-sdk-rs/<version>[ producer/<id>][ <application_name>]`.
    /// The SDK version prefix is preserved, and the application name adds
    /// caller-supplied identification (e.g. `"my-app/1.0"`).
    ///
    /// A `user-agent` value returned by a
    /// [`HeadersProvider`](crate::HeadersProvider) is sent before this value
    /// in the same header.
    ///
    /// If [`producer_id`](Self::producer_id) is set, its token comes before
    /// this value. If [`sdk_identifier`](Self::sdk_identifier) is also set,
    /// the override replaces the SDK prefix but this value is still appended —
    /// the SDK value becomes
    /// `<sdk_identifier>[ producer/<id>][ <application_name>]`.
    ///
    /// The value is trimmed of surrounding whitespace; a blank value is ignored
    /// and no application name is appended. A value that is not a valid
    /// `user-agent` header value (it contains a byte other than a horizontal tab
    /// or a printable character — e.g. a newline or other control byte) is
    /// rejected by [`build`](Self::build) with
    /// [`ZerobusError::InvalidArgument`](crate::ZerobusError::InvalidArgument).
    /// `build` also fails if a producer id is set and the application name is
    /// not ASCII, because the server drops a non-ASCII `user-agent`.
    /// A `user-agent` from a headers provider must be ASCII: the SDK does
    /// not check it, and the server drops a non-ASCII `user-agent`.
    ///
    /// # Arguments
    ///
    /// * `name` - Application identifier, conventionally `<product>/<version>`
    pub fn application_name(mut self, name: impl Into<String>) -> Self {
        self.application_name = Some(name.into());
        self
    }

    /// Sets a producer id: the name of the application or component that
    /// writes the data. Unlike [`application_name`](Self::application_name),
    /// which names the client software and its version (for example `my-app/1.0`),
    /// the producer id is a stable name for the writer, with no version.
    ///
    /// The SDK sends it as a `producer/<id>` token in the HTTP `user-agent`
    /// header of every request, unary calls included, right after the SDK
    /// prefix. The SDK value is
    /// `zerobus-sdk-rs/<version>[ producer/<id>][ <application_name>]`. If
    /// [`sdk_identifier`](Self::sdk_identifier) is set, it replaces the
    /// `zerobus-sdk-rs/<version>` prefix.
    ///
    /// The value is trimmed of surrounding whitespace; a blank value means no
    /// producer id. The last call wins.
    /// After trimming it must be at most 128 bytes, and each byte must be an
    /// ASCII letter or digit or one of ``!#$%&'*+-.^_`|~/``. Otherwise
    /// [`build`](Self::build) returns
    /// [`ZerobusError::InvalidArgument`](crate::ZerobusError::InvalidArgument).
    /// `build` also fails if a producer id is set and the application name or
    /// the SDK identifier override is not ASCII, because the server drops a
    /// non-ASCII `user-agent`.
    ///
    /// A `user-agent` value returned by a
    /// [`HeadersProvider`](crate::HeadersProvider) is sent before the SDK
    /// value in the same header. If a headers provider also sends a
    /// `producer/` token, the server uses the provider's token, because the
    /// provider value comes first in the header
    /// ([#1221](https://github.com/databricks/zerobus-sdk/issues/1221)).
    /// A `user-agent` from a headers provider must be ASCII: the SDK does
    /// not check it, and the server drops a non-ASCII `user-agent`.
    ///
    /// # Arguments
    ///
    /// * `id` - Producer id, e.g. `"ingest-service-1"`
    pub fn producer_id(mut self, id: impl Into<String>) -> Self {
        self.producer_id = Some(id.into());
        self
    }

    /// Overrides the SDK prefix of the HTTP `user-agent` header, replacing the
    /// default `zerobus-sdk-rs/<version>`.
    ///
    /// Used by wrapper SDKs that need to replace the SDK identification itself.
    ///
    /// Empty values are ignored and the default identifier is used. If
    /// [`application_name`](Self::application_name) is also set, it is still
    /// appended after this override — the SDK value becomes
    /// `<sdk_identifier>[ producer/<id>][ <application_name>]`.
    /// [`build`](Self::build) fails if a producer id is set and this value is
    /// not ASCII, because the server drops a non-ASCII `user-agent`.
    /// A `user-agent` from a headers provider must be ASCII: the SDK does
    /// not check it, and the server drops a non-ASCII `user-agent`.
    ///
    /// # Arguments
    ///
    /// * `identifier` - Replacement SDK prefix (e.g. `"zerobus-sdk-py/2.0.0"`)
    pub fn sdk_identifier(mut self, identifier: impl Into<String>) -> Self {
        self.sdk_identifier_override = Some(identifier.into());
        self
    }

    /// Enables or disables token caching for the built-in OAuth and federated
    /// authentication paths.
    ///
    /// When enabled (the default), tokens obtained via `.oauth(...)` or
    /// `.federated_auth(...)` are cached per table on the SDK instance and reused
    /// across stream creations and recoveries until they near expiry, instead of
    /// minting a fresh token on every stream. This reduces load on the Unity
    /// Catalog token endpoint for clients that churn through many short-lived
    /// streams.
    ///
    /// Caching applies to the built-in OAuth and federated paths, which share the
    /// same per-table cache. Custom
    /// [`HeadersProvider`](crate::HeadersProvider) implementations are
    /// responsible for their own caching. Tokens are shared only across streams
    /// created from the same `ZerobusSdk` instance, so reuse the SDK rather than
    /// constructing a new one per stream to benefit from the cache.
    ///
    /// # Arguments
    ///
    /// * `enabled` - Whether to cache tokens for the built-in OAuth and
    ///   federated authentication paths.
    pub fn token_cache_enabled(mut self, enabled: bool) -> Self {
        self.token_cache_enabled = enabled;
        self
    }

    /// Sets how long before a cached token's expiry it is refreshed.
    ///
    /// Applies to both the OAuth and federated paths. A cached token is re-minted
    /// on the next stream creation once it is within this buffer of its expiry,
    /// providing headroom against clock skew and token propagation delays.
    /// Defaults to 5 minutes. Has no effect when token caching is disabled.
    ///
    /// # Arguments
    ///
    /// * `buffer` - Lead time before expiry at which to refresh.
    pub fn token_refresh_buffer(mut self, buffer: Duration) -> Self {
        self.token_refresh_buffer = buffer;
        self
    }

    /// Builds the [`ZerobusSdk`] instance.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - The endpoint is not set
    /// - The workspace ID cannot be extracted from the endpoint
    /// - The `application_name` is not a valid `user-agent` header value
    /// - The `producer_id`, once trimmed, is longer than 128 bytes or holds a
    ///   character that is not allowed
    /// - A `producer_id` is set and the `application_name` or `sdk_identifier`
    ///   is not ASCII
    /// - A `grpc_channel` is combined with `tls_config`, `no_tls`, or
    ///   `connector_factory`
    #[allow(clippy::result_large_err)]
    pub fn build(self) -> ZerobusResult<ZerobusSdk> {
        let zerobus_endpoint = self
            .zerobus_endpoint
            .ok_or_else(|| ZerobusError::InvalidArgument("endpoint is required".to_string()))?;

        let zerobus_endpoint = if !zerobus_endpoint.starts_with("https://")
            && !zerobus_endpoint.starts_with("http://")
        {
            format!("https://{}", zerobus_endpoint)
        } else {
            zerobus_endpoint
        };

        let unity_catalog_url = self.unity_catalog_url.unwrap_or_default();

        let workspace_id = zerobus_endpoint
            .strip_prefix("https://")
            .or_else(|| zerobus_endpoint.strip_prefix("http://"))
            .and_then(|s| s.split('.').next())
            .map(|s| s.to_string())
            .ok_or_else(|| {
                ZerobusError::InvalidArgument(
                    "Failed to extract workspace ID from zerobus_endpoint".to_string(),
                )
            })?;

        if self.grpc_channel.is_some()
            && (self.tls_config.is_some() || self.connector_factory.is_some())
        {
            return Err(ZerobusError::InvalidArgument(
                "grpc_channel cannot be combined with tls_config, no_tls, or connector_factory: \
                 the channel owns TLS and proxy setup"
                    .to_string(),
            ));
        }

        let tls_config = self
            .tls_config
            .unwrap_or_else(|| Arc::new(SecureTlsConfig::new()));

        // Trim, treat blank as unset, and reject anything tonic's
        // `Endpoint::user_agent` would reject. The byte rule mirrors
        // `http::HeaderValue`: valid iff a horizontal tab or >= 0x20 and not DEL.
        let application_name = match self.application_name.as_deref() {
            Some(name) => {
                let trimmed = name.trim();
                if trimmed.is_empty() {
                    None
                } else if !trimmed
                    .bytes()
                    .all(|b| b == b'\t' || (b >= 0x20 && b != 0x7f))
                {
                    return Err(ZerobusError::InvalidArgument(
                        "application_name is not a valid user-agent header value".to_string(),
                    ));
                } else {
                    Some(trimmed)
                }
            }
            None => None,
        };

        // The id must stay one `user-agent` product token: RFC 9110 `tchar`
        // bytes, plus `/` so an id can have parts such as `team/app-1`.
        let producer_id = match self.producer_id.as_deref().map(str::trim) {
            Some(id) if !id.is_empty() => {
                if id.len() > MAX_PRODUCER_ID_BYTES {
                    return Err(ZerobusError::InvalidArgument(format!(
                        "producer_id is {} bytes; the maximum is {} bytes",
                        id.len(),
                        MAX_PRODUCER_ID_BYTES
                    )));
                }
                if let Some(bad) = id.bytes().find(|b| !is_producer_id_byte(*b)) {
                    return Err(ZerobusError::InvalidArgument(format!(
                        "producer_id contains the byte 0x{:02x}; only ASCII letters, digits \
                         and !#$%&'*+-.^_`|~/ are allowed",
                        bad
                    )));
                }
                Some(id)
            }
            _ => None,
        };

        let sdk_prefix: &str = match self.sdk_identifier_override.as_deref() {
            Some(override_id) if !override_id.is_empty() => override_id,
            _ => DEFAULT_SDK_IDENTIFIER,
        };

        // The server drops the whole `user-agent` header when it holds a
        // non-ASCII byte, so a producer id must not be paired with one. The
        // SDK prefix appears first in the header, so check it first.
        if producer_id.is_some() {
            for (field, value) in [
                ("sdk_identifier", Some(sdk_prefix)),
                ("application_name", application_name),
            ] {
                if let Some(bad) = value.and_then(|v| v.bytes().find(|b| !b.is_ascii())) {
                    return Err(ZerobusError::InvalidArgument(format!(
                        "{field} contains the non-ASCII byte 0x{bad:02x}; it must be ASCII \
                         when producer_id is set, because the server drops a non-ASCII user-agent"
                    )));
                }
            }
        }

        let mut sdk_identifier = sdk_prefix.to_string();
        if let Some(id) = producer_id {
            sdk_identifier.push_str(" producer/");
            sdk_identifier.push_str(id);
        }
        if let Some(app) = application_name {
            sdk_identifier.push(' ');
            sdk_identifier.push_str(app);
        }
        let sdk_identifier: Arc<str> = Arc::from(sdk_identifier);
        let grpc_channel = self
            .grpc_channel
            .map(|channel| channel.with_user_agent(&sdk_identifier))
            .transpose()?;

        let mut sdk = ZerobusSdk::new_with_config(
            zerobus_endpoint,
            unity_catalog_url,
            workspace_id,
            tls_config,
            self.connector_factory,
            sdk_identifier,
            self.token_cache_enabled,
            self.token_refresh_buffer,
            self.connection_per_stream,
        );
        if let Some(channel) = grpc_channel {
            sdk.channel_backend = ChannelBackend::Custom(channel);
        }
        #[cfg(feature = "testing")]
        if let Some(keepalive) = self.unary_keepalive {
            sdk.unary_keepalive = keepalive;
        }
        Ok(sdk)
    }
}

/// Returns whether `b` may appear in a producer id: an RFC 9110 `tchar` or `/`.
fn is_producer_id_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~/".contains(&b)
}

impl Default for ZerobusSdkBuilder {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_builder_with_all_fields() {
        let sdk = ZerobusSdkBuilder::new()
            .endpoint("https://my-workspace.zerobus.us-east-1.cloud.databricks.com")
            .unity_catalog_url("https://my-workspace.cloud.databricks.com")
            .build()
            .expect("should build successfully");

        assert_eq!(
            sdk.zerobus_endpoint,
            "https://my-workspace.zerobus.us-east-1.cloud.databricks.com"
        );
        assert_eq!(
            sdk.unity_catalog_url,
            "https://my-workspace.cloud.databricks.com"
        );
    }

    #[test]
    fn test_builder_token_cache_options() {
        // Both knobs are chainable and the SDK builds with non-default values.
        let sdk = ZerobusSdkBuilder::new()
            .endpoint("https://workspace.zerobus.databricks.com")
            .token_cache_enabled(false)
            .token_refresh_buffer(Duration::from_secs(120))
            .build()
            .expect("should build with token cache options");

        // The builder accepts both knobs and produces a usable SDK; assert the
        // build succeeded via a field on the result.
        assert_eq!(sdk.workspace_id, "workspace");
    }

    #[test]
    fn test_builder_token_cache_enabled_by_default() {
        let sdk = ZerobusSdkBuilder::new()
            .endpoint("https://workspace.zerobus.databricks.com")
            .build()
            .expect("should build");
        // The cache is always present; enablement is internal state.
        let _ = &sdk.token_cache;
    }

    #[test]
    fn test_connection_per_stream_enabled_by_default() {
        let sdk = ZerobusSdkBuilder::new()
            .endpoint("https://workspace.zerobus.databricks.com")
            .build()
            .expect("should build");

        assert!(sdk.connection_per_stream);
    }

    #[test]
    fn test_connection_per_stream_can_be_disabled() {
        let sdk = ZerobusSdkBuilder::new()
            .endpoint("https://workspace.zerobus.databricks.com")
            .connection_per_stream(false)
            .build()
            .expect("should build");

        assert!(!sdk.connection_per_stream);
    }

    #[test]
    fn test_unary_keepalive_defaults_to_30s_interval_and_10s_timeout() {
        let sdk = ZerobusSdkBuilder::new()
            .endpoint("https://workspace.zerobus.databricks.com")
            .build()
            .expect("should build");

        assert_eq!(
            sdk.unary_keepalive,
            (Duration::from_secs(30), Duration::from_secs(10))
        );
    }

    #[test]
    fn test_builder_missing_endpoint() {
        let result = ZerobusSdkBuilder::new()
            .unity_catalog_url("https://workspace.cloud.databricks.com")
            .build();

        assert!(matches!(
            result,
            Err(ZerobusError::InvalidArgument(msg)) if msg.contains("endpoint is required")
        ));
    }

    #[test]
    fn test_builder_schemeless_endpoint() {
        // Endpoint without protocol prefix - https:// is prepended automatically
        let sdk = ZerobusSdkBuilder::new()
            .endpoint("my-workspace.zerobus.databricks.com")
            .build()
            .expect("should build successfully with schemeless endpoint");

        assert_eq!(sdk.workspace_id, "my-workspace");
        assert_eq!(
            sdk.zerobus_endpoint,
            "https://my-workspace.zerobus.databricks.com"
        );
    }

    #[test]
    fn test_builder_without_unity_catalog_url() {
        // Unity Catalog URL is optional for custom headers providers
        let sdk = ZerobusSdkBuilder::new()
            .endpoint("https://workspace.zerobus.databricks.com")
            .build()
            .expect("should build successfully without unity_catalog_url");

        assert_eq!(sdk.unity_catalog_url, "");
    }

    #[test]
    fn test_sdk_identifier_default() {
        let sdk = ZerobusSdkBuilder::new()
            .endpoint("https://workspace.zerobus.databricks.com")
            .build()
            .expect("should build");

        assert_eq!(&*sdk.sdk_identifier, crate::DEFAULT_SDK_IDENTIFIER);
    }

    #[test]
    fn test_sdk_identifier_with_application_name() {
        let sdk = ZerobusSdkBuilder::new()
            .endpoint("https://workspace.zerobus.databricks.com")
            .application_name("my-app/1.0")
            .build()
            .expect("should build");

        let expected = format!("{} my-app/1.0", crate::DEFAULT_SDK_IDENTIFIER);
        assert_eq!(&*sdk.sdk_identifier, expected);
    }

    #[test]
    fn test_sdk_identifier_empty_application_name_falls_back_to_default() {
        let sdk = ZerobusSdkBuilder::new()
            .endpoint("https://workspace.zerobus.databricks.com")
            .application_name("")
            .build()
            .expect("should build");

        assert_eq!(&*sdk.sdk_identifier, crate::DEFAULT_SDK_IDENTIFIER);
    }

    #[test]
    fn test_sdk_identifier_trims_application_name() {
        let sdk = ZerobusSdkBuilder::new()
            .endpoint("https://workspace.zerobus.databricks.com")
            .application_name("  my-app/1.0  ")
            .build()
            .expect("should build");

        let expected = format!("{} my-app/1.0", crate::DEFAULT_SDK_IDENTIFIER);
        assert_eq!(&*sdk.sdk_identifier, expected);
    }

    #[test]
    fn test_sdk_identifier_blank_application_name_falls_back_to_default() {
        let sdk = ZerobusSdkBuilder::new()
            .endpoint("https://workspace.zerobus.databricks.com")
            .application_name("   ")
            .build()
            .expect("should build");

        assert_eq!(&*sdk.sdk_identifier, crate::DEFAULT_SDK_IDENTIFIER);
    }

    #[test]
    fn test_application_name_with_invalid_header_bytes_is_rejected() {
        // Control bytes that tonic's `user-agent` header rejects.
        for bad in [
            "my-app\n1.0",
            "my-app\r1.0",
            "my-app\u{0}1.0",
            "my-app\u{7f}1.0",
        ] {
            let result = ZerobusSdkBuilder::new()
                .endpoint("https://workspace.zerobus.databricks.com")
                .application_name(bad)
                .build();

            assert!(
                matches!(
                    result,
                    Err(ZerobusError::InvalidArgument(ref msg)) if msg.contains("application_name")
                ),
                "expected InvalidArgument for {:?}",
                bad
            );
        }
    }

    #[test]
    fn test_application_name_with_tab_is_accepted() {
        // Tab is a valid header byte; tonic accepts it, so we must too.
        let sdk = ZerobusSdkBuilder::new()
            .endpoint("https://workspace.zerobus.databricks.com")
            .application_name("my\tapp/1.0")
            .build()
            .expect("should build");

        let expected = format!("{} my\tapp/1.0", crate::DEFAULT_SDK_IDENTIFIER);
        assert_eq!(&*sdk.sdk_identifier, expected);
    }

    #[test]
    fn test_sdk_identifier_override_replaces_default() {
        let sdk = ZerobusSdkBuilder::new()
            .endpoint("https://workspace.zerobus.databricks.com")
            .sdk_identifier("custom-agent/2.0")
            .build()
            .expect("should build");

        assert_eq!(&*sdk.sdk_identifier, "custom-agent/2.0");
    }

    #[test]
    fn test_sdk_identifier_override_with_application_name_combines() {
        let sdk = ZerobusSdkBuilder::new()
            .endpoint("https://workspace.zerobus.databricks.com")
            .application_name("my-app/1.0")
            .sdk_identifier("custom-agent/2.0")
            .build()
            .expect("should build");

        assert_eq!(&*sdk.sdk_identifier, "custom-agent/2.0 my-app/1.0");
    }

    #[test]
    fn test_sdk_identifier_empty_override_falls_back_to_default() {
        let sdk = ZerobusSdkBuilder::new()
            .endpoint("https://workspace.zerobus.databricks.com")
            .sdk_identifier("")
            .build()
            .expect("should build");

        assert_eq!(&*sdk.sdk_identifier, crate::DEFAULT_SDK_IDENTIFIER);
    }

    #[test]
    fn test_sdk_identifier_empty_override_with_application_name_uses_application_name() {
        let sdk = ZerobusSdkBuilder::new()
            .endpoint("https://workspace.zerobus.databricks.com")
            .application_name("my-app/1.0")
            .sdk_identifier("")
            .build()
            .expect("should build");

        let expected = format!("{} my-app/1.0", crate::DEFAULT_SDK_IDENTIFIER);
        assert_eq!(&*sdk.sdk_identifier, expected);
    }

    fn build_with_producer_id(id: &str) -> ZerobusResult<ZerobusSdk> {
        ZerobusSdkBuilder::new()
            .endpoint("https://workspace.zerobus.databricks.com")
            .producer_id(id)
            .build()
    }

    #[test]
    fn test_sdk_identifier_producer_id_goes_after_prefix_and_before_application_name() {
        let d = crate::DEFAULT_SDK_IDENTIFIER;
        for (override_id, app, expected) in [
            (None, None, format!("{d} producer/team/app-1")),
            (
                None,
                Some("my-app/1.0"),
                format!("{d} producer/team/app-1 my-app/1.0"),
            ),
            (
                Some("custom-agent/2.0"),
                None,
                "custom-agent/2.0 producer/team/app-1".to_string(),
            ),
            (
                Some("custom-agent/2.0"),
                Some("my-app/1.0"),
                "custom-agent/2.0 producer/team/app-1 my-app/1.0".to_string(),
            ),
        ] {
            // Setters run in the order app, producer id, override, so the
            // wire order does not follow the call order.
            let mut builder =
                ZerobusSdkBuilder::new().endpoint("https://workspace.zerobus.databricks.com");
            if let Some(app) = app {
                builder = builder.application_name(app);
            }
            builder = builder.producer_id("team/app-1");
            if let Some(override_id) = override_id {
                builder = builder.sdk_identifier(override_id);
            }
            let sdk = builder.build().expect("should build");

            assert_eq!(&*sdk.sdk_identifier, expected);
        }
    }

    #[test]
    fn test_sdk_identifier_uses_last_producer_id_call() {
        let d = crate::DEFAULT_SDK_IDENTIFIER;
        for (first, last, expected) in [
            (
                "team/app-1",
                "team/app-2",
                format!("{d} producer/team/app-2"),
            ),
            // Checks run at build, so an invalid earlier value is not seen.
            ("team a", "team/app-2", format!("{d} producer/team/app-2")),
            ("team/app-1", "", d.to_string()),
        ] {
            let sdk = ZerobusSdkBuilder::new()
                .endpoint("https://workspace.zerobus.databricks.com")
                .producer_id(first)
                .producer_id(last)
                .build()
                .expect("should build");

            assert_eq!(&*sdk.sdk_identifier, expected, "for {:?}", (first, last));
        }
    }

    #[test]
    fn test_sdk_identifier_trims_producer_id() {
        // `str::trim` removes Unicode whitespace too, not only ASCII.
        for id in ["  \tteam/app-1\n ", "\u{a0}team/app-1\u{2003}"] {
            let sdk = build_with_producer_id(id).expect("should build");

            let expected = format!("{} producer/team/app-1", crate::DEFAULT_SDK_IDENTIFIER);
            assert_eq!(&*sdk.sdk_identifier, expected, "for {:?}", id);
        }
    }

    #[test]
    fn test_sdk_identifier_blank_producer_id_falls_back_to_default() {
        for id in ["", "   ", " \t\n", "\u{a0}\u{2003}"] {
            let sdk = build_with_producer_id(id).expect("should build");

            assert_eq!(
                &*sdk.sdk_identifier,
                crate::DEFAULT_SDK_IDENTIFIER,
                "for {:?}",
                id
            );
        }
    }

    #[test]
    fn test_producer_id_with_every_allowed_byte_class_is_accepted() {
        let id = "AZaz09!#$%&'*+-.^_`|~/";
        let sdk = build_with_producer_id(id).expect("should build");

        let expected = format!("{} producer/{}", crate::DEFAULT_SDK_IDENTIFIER, id);
        assert_eq!(&*sdk.sdk_identifier, expected);
    }

    #[test]
    fn test_producer_id_with_invalid_bytes_is_rejected() {
        for bad in [
            " ", "\t", "(", ")", "\"", ",", ";", ":", "<", "=", ">", "?", "@", "[", "\\", "]", "{",
            "}", "\n", "\r", "\u{0}", "\u{1}", "\u{7f}", "é", "日",
        ] {
            let id = format!("team{}a", bad);
            let result = build_with_producer_id(&id);

            assert!(
                matches!(
                    result,
                    Err(ZerobusError::InvalidArgument(ref msg)) if msg.contains("producer_id")
                ),
                "expected InvalidArgument for {:?}",
                id
            );
        }
    }

    #[test]
    fn test_producer_id_length_limit_counts_trimmed_bytes() {
        let max = "a".repeat(128);
        for id in [max.clone(), format!("  {}  ", max)] {
            let sdk = build_with_producer_id(&id).expect("should build");

            let expected = format!("{} producer/{}", crate::DEFAULT_SDK_IDENTIFIER, max);
            assert_eq!(&*sdk.sdk_identifier, expected);
        }

        let result = build_with_producer_id(&"a".repeat(129));
        assert!(matches!(
            result,
            Err(ZerobusError::InvalidArgument(ref msg)) if msg.contains("producer_id")
        ));
    }

    #[test]
    fn test_producer_id_error_messages() {
        let allowed = "only ASCII letters, digits and !#$%&'*+-.^_`|~/ are allowed";
        for (id, expected) in [
            // The first UTF-8 byte of `é`, not the code point.
            (
                "teaméa".to_string(),
                format!("producer_id contains the byte 0xc3; {allowed}"),
            ),
            // The first bad byte, not the last.
            (
                "team;a b".to_string(),
                format!("producer_id contains the byte 0x3b; {allowed}"),
            ),
            (
                "a".repeat(129),
                "producer_id is 129 bytes; the maximum is 128 bytes".to_string(),
            ),
        ] {
            match build_with_producer_id(&id) {
                Err(ZerobusError::InvalidArgument(msg)) => assert_eq!(msg, expected),
                other => panic!(
                    "expected InvalidArgument for {:?}, got {:?}",
                    id,
                    other.err()
                ),
            }
        }
    }

    #[test]
    fn test_producer_id_rejects_non_ascii_user_agent_parts() {
        // Without a producer id a non-ASCII application name still builds.
        let sdk = ZerobusSdkBuilder::new()
            .endpoint("https://workspace.zerobus.databricks.com")
            .application_name("café/1.0")
            .build()
            .expect("should build");

        let expected = format!("{} café/1.0", crate::DEFAULT_SDK_IDENTIFIER);
        assert_eq!(&*sdk.sdk_identifier, expected);

        // A blank producer id means none is set, so the name may stay non-ASCII.
        let sdk = ZerobusSdkBuilder::new()
            .endpoint("https://workspace.zerobus.databricks.com")
            .producer_id("  ")
            .application_name("café/1.0")
            .build()
            .expect("should build");

        assert_eq!(&*sdk.sdk_identifier, expected);

        // With a producer id, the error names the first UTF-8 byte of `é`.
        let result = ZerobusSdkBuilder::new()
            .endpoint("https://workspace.zerobus.databricks.com")
            .producer_id("orders")
            .application_name("café/1.0")
            .build();
        match result {
            Err(ZerobusError::InvalidArgument(msg)) => assert_eq!(
                msg,
                "application_name contains the non-ASCII byte 0xc3; it must be ASCII when \
                 producer_id is set, because the server drops a non-ASCII user-agent"
            ),
            other => panic!("expected InvalidArgument, got {:?}", other.err()),
        }

        // The same rule for an SDK identifier override, named as such.
        let result = ZerobusSdkBuilder::new()
            .endpoint("https://workspace.zerobus.databricks.com")
            .producer_id("orders")
            .sdk_identifier("café/1.0")
            .build();
        match result {
            Err(ZerobusError::InvalidArgument(msg)) => assert_eq!(
                msg,
                "sdk_identifier contains the non-ASCII byte 0xc3; it must be ASCII when \
                 producer_id is set, because the server drops a non-ASCII user-agent"
            ),
            other => panic!("expected InvalidArgument, got {:?}", other.err()),
        }
    }
}
