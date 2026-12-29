//! gRPC channels for streaming and unary clients.
//!
//! A custom service manages its own connections. Only native channels track
//! individual dials, rotate TLS settings and replace stalled connections.
//!
//! A [`TonicSource`] hands out the channel for gRPC streams and unary
//! clients. Before it reuses a channel, it reads the TLS settings again and
//! opens a new channel if they changed, so rotated certificates reach a shared
//! channel, recovery attempts and unary calls, not only new dedicated channels.
//! It also opens a new channel after a caller [discards](TonicSource::discard)
//! the current one because an attempt on it timed out. A channel whose
//! connection hadn't opened a stream before the attempt started is kept, since
//! it may still be dialing.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use hyper_util::client::legacy::connect::HttpConnector;
use tonic::codegen::http::Uri;
use tonic::codegen::Service;
use tonic::transport::{Channel, Endpoint};
use tracing::{debug, info, warn};

use crate::databricks::zerobus::zerobus_client::ZerobusClient;
use crate::proxy::{self, ConnectorFactory};
use crate::tls_config::{ResolvedTls, TlsFingerprint};
use crate::{TlsConfig, ZerobusError, ZerobusResult};

#[cfg(not(feature = "internal-grpc-channel"))]
type RpcChannel = Channel;
#[cfg(feature = "internal-grpc-channel")]
type RpcChannel = crate::internal_grpc::RpcChannel;
pub(crate) type RpcClient = ZerobusClient<RpcChannel>;

pub(crate) fn configure(channel: RpcChannel) -> RpcClient {
    ZerobusClient::new(channel)
        .max_decoding_message_size(usize::MAX)
        .max_encoding_message_size(usize::MAX)
}

/// The lifetime and sharing policy for a gRPC channel.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ChannelUse {
    /// One stream or multiplexed lane, including its recovery attempts.
    DedicatedStream,
    /// All streams on an SDK with `connection_per_stream(false)`.
    SharedStream,
    /// All unary clients on one SDK, separate from its streams.
    Unary,
}

pub(crate) enum GrpcChannelSource {
    Native(TonicSource),
    #[cfg(feature = "internal-grpc-channel")]
    Custom(crate::internal_grpc::CustomSource),
}

pub(crate) enum ChannelLease {
    Native(TonicLease),
    #[cfg(feature = "internal-grpc-channel")]
    Custom(RpcClient),
}

impl ChannelLease {
    pub(crate) fn client(&self) -> &RpcClient {
        match self {
            Self::Native(lease) => &lease.client,
            #[cfg(feature = "internal-grpc-channel")]
            Self::Custom(client) => client,
        }
    }

    pub(crate) fn into_client(self) -> RpcClient {
        match self {
            Self::Native(lease) => lease.client,
            #[cfg(feature = "internal-grpc-channel")]
            Self::Custom(client) => client,
        }
    }

    pub(crate) fn mark_stream_opened(&self) {
        match self {
            Self::Native(lease) => lease.mark_stream_opened(),
            #[cfg(feature = "internal-grpc-channel")]
            Self::Custom(_) => (),
        }
    }
}

impl GrpcChannelSource {
    pub(crate) async fn client(&self) -> ZerobusResult<ChannelLease> {
        match self {
            Self::Native(source) => source.client().await.map(ChannelLease::Native),
            #[cfg(feature = "internal-grpc-channel")]
            Self::Custom(source) => source.client().await.map(ChannelLease::Custom),
        }
    }

    pub(crate) async fn discard(&self, lease: &ChannelLease) {
        match (self, lease) {
            (Self::Native(source), ChannelLease::Native(lease)) => source.discard(lease).await,
            #[cfg(feature = "internal-grpc-channel")]
            _ => (),
        }
    }

    #[cfg(feature = "internal-grpc-channel")]
    pub(crate) fn origin(&self) -> Option<crate::internal_grpc::Origin> {
        match self {
            Self::Native(_) => None,
            Self::Custom(source) => Some(source.origin()),
        }
    }
}

pub(crate) fn native_client(channel: Channel) -> RpcClient {
    #[cfg(feature = "internal-grpc-channel")]
    let channel = crate::internal_grpc::native(channel);
    configure(channel)
}

pub(crate) struct TonicSource {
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
    client: RpcClient,
    tls: TlsFingerprint,
    generation: u64,
    /// Set by [`TonicSource::discard`] to the channel's dial count at the
    /// time. The next caller opens a new channel unless the channel has dialed
    /// since, which means the connection given up on is gone already.
    discarded_at_dial: Option<u64>,
    connection: Arc<ConnectionState>,
}

impl OpenChannel {
    fn lease(&self) -> TonicLease {
        // Read the count first: a dial between the two reads clears the mark,
        // and a dial after both leaves the recorded count behind.
        let dials = self.connection.dials.load(Ordering::Acquire);
        let opened = self.connection.stream_opened.load(Ordering::Acquire);
        TonicLease {
            client: self.client.clone(),
            generation: self.generation,
            opened_at_dial: opened.then_some(dials),
            connection: Arc::clone(&self.connection),
        }
    }

    fn discard_applies(&self) -> bool {
        self.discarded_at_dial == Some(self.connection.dials.load(Ordering::Acquire))
    }
}

/// What a channel's connector has seen of its connections.
#[derive(Debug, Default)]
struct ConnectionState {
    /// Dials started so far.
    dials: AtomicU64,
    /// Whether a stream has opened on the current connection. Each dial
    /// clears it.
    stream_opened: AtomicBool,
}

/// A client on the source's current channel. Pass it to
/// [`TonicSource::discard`] to stop reusing that channel.
#[derive(Debug)]
pub(crate) struct TonicLease {
    client: RpcClient,
    generation: u64,
    /// The channel's dial count, if a stream had already opened on its current
    /// connection when the lease was taken.
    opened_at_dial: Option<u64>,
    connection: Arc<ConnectionState>,
}

impl TonicLease {
    /// Records that a stream opened on the channel's current connection, which
    /// shows that connection finished dialing.
    fn mark_stream_opened(&self) {
        self.connection.stream_opened.store(true, Ordering::Release);
    }
}

impl TonicSource {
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
    async fn client(&self) -> ZerobusResult<TonicLease> {
        let mut current = self.current.lock().await;
        if let Some(open) = current.as_ref() {
            let (lease, discarded) = (open.lease(), open.discard_applies());
            return match self.reopen(open, discarded) {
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
    /// `lease` is on the current one and a stream had already opened on that
    /// channel's current connection when the lease was taken. Otherwise the
    /// connection may still be dialing, or only came up during the attempt,
    /// and a new channel would start the dial over, so the channel is kept.
    /// For the same reason, a dial since the lease was taken, for example by
    /// another stream on a shared channel, cancels the discard.
    ///
    /// A lease on a channel that was already replaced changes nothing, so
    /// callers whose attempts on the same channel failed together replace it
    /// only once. Streams already open on the discarded channel keep it until
    /// they end.
    async fn discard(&self, lease: &TonicLease) {
        let Some(dials) = lease.opened_at_dial else {
            debug!("Keeping the gRPC channel: it wasn't up when the attempt started");
            return;
        };
        let mut current = self.current.lock().await;
        // A discard for an older dial can never apply, so it mustn't replace a
        // newer one.
        if let Some(open) = current.as_mut().filter(|open| {
            open.generation == lease.generation
                && open.connection.dials.load(Ordering::Acquire) == dials
        }) {
            open.discarded_at_dial = Some(dials);
        }
    }

    fn reopen(&self, open: &OpenChannel, discarded: bool) -> ZerobusResult<Option<OpenChannel>> {
        let settings = self.tls_config.tls_settings()?;
        let resolved = settings.resolve()?;
        if !discarded && resolved.fingerprint() == open.tls {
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
        let connection = Arc::new(ConnectionState::default());
        let channel = match proxy_connector {
            Some(pc) => endpoint.connect_with_connector_lazy(TrackDials {
                inner: pc,
                connection: Arc::clone(&connection),
            }),
            None => {
                // What `Endpoint::connect_lazy` uses, given that the endpoint sets
                // no TCP options.
                let mut http = HttpConnector::new();
                http.enforce_http(false);
                http.set_nodelay(true);
                endpoint.connect_with_connector_lazy(TrackDials {
                    inner: http,
                    connection: Arc::clone(&connection),
                })
            }
        };

        Ok(OpenChannel {
            client: native_client(channel),
            tls: tls.fingerprint(),
            generation: self.opened.fetch_add(1, Ordering::Relaxed),
            discarded_at_dial: None,
            connection,
        })
    }
}

/// A connector that counts the channel's dials and clears the mark that a
/// stream opened on each one, since a new connection hasn't opened a stream yet.
#[derive(Clone)]
struct TrackDials<C> {
    inner: C,
    connection: Arc<ConnectionState>,
}

impl<C: Service<Uri>> Service<Uri> for TrackDials<C> {
    type Response = C::Response;
    type Error = C::Error;
    type Future = C::Future;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, uri: Uri) -> Self::Future {
        // Clear before counting, so a discard that sees the new count also sees
        // the cleared mark.
        self.connection
            .stream_opened
            .store(false, Ordering::Release);
        self.connection.dials.fetch_add(1, Ordering::Release);
        self.inner.call(uri)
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

    fn source(tls_config: Arc<SwitchableTlsConfig>) -> TonicSource {
        source_for("https://localhost:443", "zerobus-test", tls_config)
    }

    fn source_for(
        endpoint: &str,
        sdk_identifier: &str,
        tls_config: Arc<SwitchableTlsConfig>,
    ) -> TonicSource {
        TonicSource::new(
            endpoint.to_string(),
            Arc::from(sdk_identifier),
            tls_config,
            None,
        )
    }

    async fn current_fingerprint(source: &TonicSource) -> TlsFingerprint {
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

    /// A lease taken after a stream opened on the source's channel.
    async fn lease_after_a_stream_opened(source: &TonicSource) -> TonicLease {
        source.client().await.unwrap().mark_stream_opened();
        source.client().await.unwrap()
    }

    #[tokio::test]
    async fn discard_makes_the_next_client_call_open_a_new_channel() {
        let tls = SwitchableTlsConfig::new(settings_for("a.example.com"));
        let source = source(tls);
        let discarded = lease_after_a_stream_opened(&source).await;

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
        let first = lease_after_a_stream_opened(&source).await;
        let also_first = source.client().await.unwrap();
        source.discard(&first).await;
        let replacement = lease_after_a_stream_opened(&source).await;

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
        let discarded = lease_after_a_stream_opened(&source).await;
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
    async fn discard_keeps_a_channel_that_has_not_opened_a_stream() {
        let tls = SwitchableTlsConfig::new(settings_for("a.example.com"));
        let source = source(tls);
        let still_dialing = source.client().await.unwrap();

        source.discard(&still_dialing).await;

        assert_eq!(
            source.client().await.unwrap().generation,
            still_dialing.generation
        );
    }

    #[tokio::test]
    async fn discard_keeps_a_channel_whose_first_stream_opened_during_the_attempt() {
        let tls = SwitchableTlsConfig::new(settings_for("a.example.com"));
        let source = source(tls);
        let attempt = source.client().await.unwrap();
        // Another stream on the shared channel opens before the attempt times out.
        source.client().await.unwrap().mark_stream_opened();

        source.discard(&attempt).await;

        assert_eq!(
            source.client().await.unwrap().generation,
            attempt.generation
        );
    }

    struct NoopConnector;

    impl Service<Uri> for NoopConnector {
        type Response = ();
        type Error = std::convert::Infallible;
        type Future = std::future::Ready<Result<(), Self::Error>>;

        fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, _: Uri) -> Self::Future {
            std::future::ready(Ok(()))
        }
    }

    fn dial(lease: &TonicLease) {
        let mut connector = TrackDials {
            inner: NoopConnector,
            connection: Arc::clone(&lease.connection),
        };
        let _dial = connector.call(Uri::from_static("http://localhost"));
    }

    #[tokio::test]
    async fn dialing_counts_the_dial_and_clears_the_mark_that_a_stream_opened() {
        let source = source(SwitchableTlsConfig::new(settings_for("a.example.com")));
        let lease = source.client().await.unwrap();
        lease.mark_stream_opened();

        dial(&lease);

        assert!(!lease.connection.stream_opened.load(Ordering::Acquire));
        assert_eq!(lease.connection.dials.load(Ordering::Acquire), 1);
    }

    #[tokio::test]
    async fn a_dial_after_a_discard_cancels_it() {
        let source = source(SwitchableTlsConfig::new(settings_for("a.example.com")));
        let discarded = lease_after_a_stream_opened(&source).await;
        source.discard(&discarded).await;

        // Another stream on the shared channel redials it before the retry.
        dial(&discarded);

        assert_eq!(
            source.client().await.unwrap().generation,
            discarded.generation
        );
    }

    #[tokio::test]
    async fn a_stale_discard_leaves_a_newer_one_in_place() {
        let source = source(SwitchableTlsConfig::new(settings_for("a.example.com")));
        let stale = lease_after_a_stream_opened(&source).await;
        // Another stream redials the shared channel, opens on it, and its
        // connection stops answering too.
        dial(&stale);
        let current = lease_after_a_stream_opened(&source).await;
        source.discard(&current).await;

        source.discard(&stale).await;

        assert_ne!(
            source.client().await.unwrap().generation,
            current.generation
        );
    }

    /// A loopback address that refuses connections.
    fn refused_address() -> std::net::SocketAddr {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.local_addr().unwrap()
    }

    /// Sends one call through a lease from `source`, which fails to connect,
    /// and checks that the channel's connector saw the dial.
    async fn assert_channel_tracks_its_dials(source: TonicSource) {
        let lease = source.client().await.unwrap();
        lease.mark_stream_opened();

        let mut client = lease.client.clone();
        let call = client.retire_stream(crate::databricks::zerobus::RetireStreamRequest::default());
        let result = tokio::time::timeout(Duration::from_secs(10), call)
            .await
            .expect("a refused connection fails at once");

        assert!(result.is_err());
        assert_eq!(lease.connection.dials.load(Ordering::Acquire), 1);
        assert!(!lease.connection.stream_opened.load(Ordering::Acquire));
    }

    #[tokio::test]
    async fn a_direct_channel_tracks_its_dials() {
        // A factory replaces the proxy environment variables, so this one keeps
        // the channel direct on any machine.
        let factory: ConnectorFactory = Arc::new(|_| None);
        let source = TonicSource::new(
            format!("https://{}", refused_address()),
            Arc::from("zerobus-test"),
            SwitchableTlsConfig::new(TlsSettings::new()),
            Some(factory),
        );

        assert_channel_tracks_its_dials(source).await;
    }

    #[tokio::test]
    async fn a_proxied_channel_tracks_its_dials() {
        let proxy = format!("http://{}", refused_address());
        let factory: ConnectorFactory =
            Arc::new(move |_| Some(proxy::ProxyConnector::new(&proxy).expect("valid proxy URL")));
        let source = TonicSource::new(
            format!("https://{}", refused_address()),
            Arc::from("zerobus-test"),
            SwitchableTlsConfig::new(TlsSettings::new()),
            Some(factory),
        );

        assert_channel_tracks_its_dials(source).await;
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
