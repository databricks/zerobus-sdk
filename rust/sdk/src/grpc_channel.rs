//! gRPC channels that follow changes to the TLS settings.
//!
//! A [`GrpcChannelSource`] hands out the channel for gRPC streams and unary
//! clients. Before it reuses a channel, it reads the TLS settings again and
//! opens a new channel if they changed, so rotated certificates reach a shared
//! channel, recovery attempts and unary calls, not only new dedicated channels.
//! It also opens a new channel after a caller [discards](GrpcChannelSource::discard)
//! the current one, for example because an attempt on it timed out.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use tonic::transport::{Channel, Endpoint};
use tracing::{info, warn};

use crate::databricks::zerobus::zerobus_client::ZerobusClient;
use crate::proxy::{self, ConnectorFactory};
use crate::tls_config::{ResolvedTls, TlsFingerprint};
use crate::{TlsConfig, ZerobusError, ZerobusResult};

pub(crate) struct GrpcChannelSource {
    endpoint: String,
    sdk_identifier: Arc<str>,
    tls_config: Arc<dyn TlsConfig>,
    connector_factory: Option<ConnectorFactory>,
    /// HTTP/2 keepalive interval and timeout of every channel opened, if set.
    keepalive: Option<(Duration, Duration)>,
    current: tokio::sync::Mutex<Option<OpenChannel>>,
    /// Number of channels opened so far, which numbers each channel.
    opened: AtomicU64,
}

struct OpenChannel {
    client: ZerobusClient<Channel>,
    tls: TlsFingerprint,
    generation: u64,
    /// Set by [`GrpcChannelSource::discard`]: the next caller opens a new channel.
    discarded: bool,
}

impl OpenChannel {
    fn lease(&self) -> ChannelLease {
        ChannelLease {
            client: self.client.clone(),
            generation: self.generation,
        }
    }
}

/// A client on the source's current channel. Pass it to
/// [`GrpcChannelSource::discard`] to stop reusing that channel.
#[derive(Debug)]
pub(crate) struct ChannelLease {
    pub(crate) client: ZerobusClient<Channel>,
    generation: u64,
}

impl GrpcChannelSource {
    pub(crate) fn new(
        endpoint: String,
        sdk_identifier: Arc<str>,
        tls_config: Arc<dyn TlsConfig>,
        connector_factory: Option<ConnectorFactory>,
    ) -> Self {
        Self {
            endpoint,
            sdk_identifier,
            tls_config,
            connector_factory,
            keepalive: None,
            current: tokio::sync::Mutex::new(None),
            opened: AtomicU64::new(0),
        }
    }

    /// Makes every channel this source opens send an HTTP/2 PING after
    /// `interval` without a received frame, only while a call is in flight, and
    /// close the connection if the reply takes longer than `timeout`.
    pub(crate) fn with_keepalive(mut self, interval: Duration, timeout: Duration) -> Self {
        self.keepalive = Some((interval, timeout));
        self
    }

    /// Returns the channel for the next stream, recovery or unary attempt.
    ///
    /// The first call opens the channel and returns any error. Later calls read
    /// the TLS settings again and open a new channel if they changed or the
    /// current channel was discarded. If the settings can't be read or applied
    /// at that point, the current channel is kept, so a broken rotation doesn't
    /// take down a channel that still works.
    pub(crate) async fn client(&self) -> ZerobusResult<ChannelLease> {
        let mut current = self.current.lock().await;
        if let Some(open) = current.as_ref() {
            let (lease, discarded) = (open.lease(), open.discarded);
            return match self.reopen(open) {
                Ok(None) => Ok(lease),
                Ok(Some(reopened)) => {
                    if discarded {
                        info!("Opening a new gRPC channel in place of a discarded one");
                    } else {
                        info!("TLS settings changed; opening a new gRPC channel");
                    }
                    let lease = reopened.lease();
                    *current = Some(reopened);
                    Ok(lease)
                }
                Err(err) => {
                    warn!(error = %err, "Keeping the current gRPC channel: cannot use the current TLS settings");
                    Ok(lease)
                }
            };
        }

        let settings = self.tls_config.tls_settings()?;
        let opened = self.open(&settings.resolve()?)?;
        let lease = opened.lease();
        *current = Some(opened);
        Ok(lease)
    }

    /// Makes the next [`client`](Self::client) call open a new channel, if
    /// `lease` is on the current one. A lease on a channel that was already
    /// replaced changes nothing, so callers whose attempts on the same channel
    /// failed together replace it only once. Streams already open on the
    /// discarded channel keep it until they end.
    pub(crate) async fn discard(&self, lease: &ChannelLease) {
        let mut current = self.current.lock().await;
        if let Some(open) = current
            .as_mut()
            .filter(|open| open.generation == lease.generation)
        {
            open.discarded = true;
        }
    }

    fn reopen(&self, open: &OpenChannel) -> ZerobusResult<Option<OpenChannel>> {
        let settings = self.tls_config.tls_settings()?;
        let resolved = settings.resolve()?;
        if !open.discarded && resolved.fingerprint() == open.tls {
            return Ok(None);
        }
        self.open(&resolved).map(Some)
    }

    fn open(&self, tls: &ResolvedTls<'_>) -> ZerobusResult<OpenChannel> {
        let mut endpoint = base_endpoint(&self.endpoint, &self.sdk_identifier)?;
        if let Some((interval, timeout)) = self.keepalive {
            endpoint = endpoint
                .http2_keep_alive_interval(interval)
                .keep_alive_timeout(timeout)
                .keep_alive_while_idle(false);
        }
        let endpoint = tls.apply(endpoint)?;
        let host = endpoint.uri().host().unwrap_or_default().to_string();
        let proxy_connector = proxy::resolve_connector(&host, self.connector_factory.as_ref())?;
        let channel = match proxy_connector {
            Some(pc) => endpoint.connect_with_connector_lazy(pc),
            None => endpoint.connect_lazy(),
        };

        Ok(OpenChannel {
            client: ZerobusClient::new(channel)
                .max_decoding_message_size(usize::MAX)
                .max_encoding_message_size(usize::MAX),
            tls: tls.fingerprint(),
            generation: self.opened.fetch_add(1, Ordering::Relaxed),
            discarded: false,
        })
    }
}

/// Parses `endpoint` and sets the `user-agent` header. Both fail the same way on
/// every attempt, so the errors are not retryable.
pub(crate) fn base_endpoint(endpoint: &str, sdk_identifier: &str) -> ZerobusResult<Endpoint> {
    Endpoint::from_shared(endpoint.to_string())
        .map_err(|err| ZerobusError::InvalidZerobusEndpointError(format!("{endpoint}: {err}")))?
        .user_agent(sdk_identifier)
        .map_err(|err| ZerobusError::InvalidArgument(err.to_string()))
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Mutex;

    use super::*;
    use crate::TlsSettings;

    /// Returns whatever settings the test last set, and counts the calls.
    struct SwitchableTlsConfig {
        settings: Mutex<ZerobusResult<TlsSettings>>,
        calls: AtomicUsize,
    }

    impl SwitchableTlsConfig {
        fn new(settings: TlsSettings) -> Arc<Self> {
            Arc::new(Self {
                settings: Mutex::new(Ok(settings)),
                calls: AtomicUsize::new(0),
            })
        }

        fn set(&self, settings: ZerobusResult<TlsSettings>) {
            *self.settings.lock().unwrap() = settings;
        }
    }

    impl TlsConfig for SwitchableTlsConfig {
        fn tls_settings(&self) -> ZerobusResult<TlsSettings> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            self.settings.lock().unwrap().clone()
        }
    }

    // The domain name is part of the fingerprint, so changing it stands in for
    // rotated certificates without needing real ones.
    fn settings_for(domain_name: &str) -> TlsSettings {
        TlsSettings::new().with_domain_name(domain_name)
    }

    fn source(tls_config: Arc<SwitchableTlsConfig>) -> GrpcChannelSource {
        source_for("https://localhost:443", "zerobus-test", tls_config)
    }

    fn source_for(
        endpoint: &str,
        sdk_identifier: &str,
        tls_config: Arc<SwitchableTlsConfig>,
    ) -> GrpcChannelSource {
        GrpcChannelSource::new(
            endpoint.to_string(),
            Arc::from(sdk_identifier),
            tls_config,
            None,
        )
    }

    async fn current_fingerprint(source: &GrpcChannelSource) -> TlsFingerprint {
        source.current.lock().await.as_ref().unwrap().tls
    }

    #[tokio::test]
    async fn client_reuses_the_channel_while_the_settings_are_unchanged() {
        let tls = SwitchableTlsConfig::new(settings_for("a.example.com"));
        let source = source(Arc::clone(&tls));

        source.client().await.unwrap();
        let first = current_fingerprint(&source).await;
        source.client().await.unwrap();

        assert_eq!(current_fingerprint(&source).await, first);
        // Each call reads the settings, so a change would be noticed.
        assert_eq!(tls.calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn client_opens_a_new_channel_when_the_settings_change() {
        let tls = SwitchableTlsConfig::new(settings_for("a.example.com"));
        let source = source(Arc::clone(&tls));
        source.client().await.unwrap();
        let first = current_fingerprint(&source).await;

        tls.set(Ok(settings_for("b.example.com")));
        source.client().await.unwrap();

        assert_ne!(current_fingerprint(&source).await, first);
    }

    #[tokio::test]
    async fn client_keeps_the_channel_when_the_settings_can_no_longer_be_read() {
        let tls = SwitchableTlsConfig::new(settings_for("a.example.com"));
        let source = source(Arc::clone(&tls));
        source.client().await.unwrap();
        let first = current_fingerprint(&source).await;

        tls.set(Err(ZerobusError::InvalidArgument(
            "cannot read TLS file".to_string(),
        )));

        assert!(source.client().await.is_ok());
        assert_eq!(current_fingerprint(&source).await, first);
    }

    #[tokio::test]
    async fn client_keeps_the_channel_when_new_settings_cannot_be_applied() {
        let tls = SwitchableTlsConfig::new(settings_for("a.example.com"));
        let source = source(Arc::clone(&tls));
        source.client().await.unwrap();
        let first = current_fingerprint(&source).await;

        // Trusts no CA, so applying the settings fails.
        tls.set(Ok(TlsSettings::new().without_native_roots()));

        assert!(source.client().await.is_ok());
        assert_eq!(current_fingerprint(&source).await, first);
    }

    #[tokio::test]
    async fn discard_makes_the_next_client_call_open_a_new_channel() {
        let tls = SwitchableTlsConfig::new(settings_for("a.example.com"));
        let source = source(tls);
        let discarded = source.client().await.unwrap();

        source.discard(&discarded).await;
        let replacement = source.client().await.unwrap();

        assert_ne!(replacement.generation, discarded.generation);
        assert_eq!(
            source.client().await.unwrap().generation,
            replacement.generation
        );
    }

    #[tokio::test]
    async fn discard_of_an_already_replaced_channel_keeps_the_current_one() {
        let tls = SwitchableTlsConfig::new(settings_for("a.example.com"));
        let source = source(tls);
        let first = source.client().await.unwrap();
        let also_first = source.client().await.unwrap();
        source.discard(&first).await;
        let replacement = source.client().await.unwrap();

        source.discard(&also_first).await;

        assert_eq!(
            source.client().await.unwrap().generation,
            replacement.generation
        );
    }

    #[tokio::test]
    async fn discarded_channel_is_kept_until_the_settings_can_be_read() {
        let tls = SwitchableTlsConfig::new(settings_for("a.example.com"));
        let source = source(Arc::clone(&tls));
        let discarded = source.client().await.unwrap();
        source.discard(&discarded).await;

        tls.set(Err(ZerobusError::InvalidArgument(
            "cannot read TLS file".to_string(),
        )));
        assert_eq!(
            source.client().await.unwrap().generation,
            discarded.generation
        );

        tls.set(Ok(settings_for("a.example.com")));
        assert_ne!(
            source.client().await.unwrap().generation,
            discarded.generation
        );
    }

    #[tokio::test]
    async fn first_client_call_reports_setup_errors() {
        let tls = SwitchableTlsConfig::new(TlsSettings::new().without_native_roots());
        let source = source(tls);

        let err = source.client().await.unwrap_err();

        assert!(matches!(err, ZerobusError::InvalidArgument(_)), "{err:?}");
        assert!(source.current.lock().await.is_none());
    }

    /// The first open runs inside the stream's retry loop, so an endpoint or a
    /// `user-agent` that can never work must not be retryable.
    #[tokio::test]
    async fn first_client_call_reports_an_invalid_endpoint_or_user_agent_as_not_retryable() {
        let tls = || SwitchableTlsConfig::new(TlsSettings::new());

        let err = source_for("https://bad host.example.com", "zerobus-test", tls())
            .client()
            .await
            .unwrap_err();
        assert!(
            matches!(err, ZerobusError::InvalidZerobusEndpointError(_)),
            "{err:?}"
        );
        assert!(!err.is_retryable());
        assert!(err.to_string().contains("bad host.example.com"), "{err}");

        let err = source_for("https://localhost:443", "zerobus-test\n", tls())
            .client()
            .await
            .unwrap_err();
        assert!(matches!(err, ZerobusError::InvalidArgument(_)), "{err:?}");
        assert!(!err.is_retryable());
    }
}
