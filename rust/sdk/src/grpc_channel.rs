//! gRPC channels that follow changes to the TLS settings.
//!
//! A [`GrpcChannelSource`] hands out the channel for gRPC streams and unary
//! clients, and opens a new one when the TLS settings change. The fallback rule
//! for a replaced channel is in the TLS Configuration section of the Rust README.

use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll};
use std::time::Duration;

use tokio::sync::Notify;
use tonic::body::Body;
use tonic::codegen::{http, BoxFuture, Service};
use tonic::transport::{Channel, Endpoint};
use tracing::{info, warn};

use crate::databricks::zerobus::zerobus_client::ZerobusClient;
use crate::grpc_status::GrpcStatus;
use crate::proxy::{self, ConnectorFactory};
use crate::tls_config::{
    ResolvedTls, SettingsInputs, TlsFingerprint, TrustFingerprint, TrustInputs,
};
use crate::{TlsConfig, TlsSettings, ZerobusError, ZerobusResult};

/// The gRPC client that streams use.
pub(crate) type GrpcClient = ZerobusClient<TrackedChannel>;

pub(crate) struct GrpcChannelSource {
    endpoint: String,
    sdk_identifier: Arc<str>,
    tls_config: Arc<dyn TlsConfig>,
    connector_factory: Option<ConnectorFactory>,
    /// HTTP/2 keepalive interval and timeout of every channel opened, if set.
    keepalive: Option<(Duration, Duration)>,
    /// Counts failed calls across this source's channels, to order the failures.
    failures: Arc<AtomicU64>,
    channels: Mutex<Option<Channels>>,
    file_read: Arc<FileRead>,
}

/// Whether a blocking read of TLS files is in flight.
///
/// One read runs at a time, so calls that come in while a certificate volume
/// stalls don't each hold a blocking thread. A gRPC channel source and an Arrow
/// Flight stream each keep one.
#[derive(Default)]
pub(crate) struct FileRead {
    in_flight: AtomicBool,
    done: Notify,
    /// The result of the last read, for the next caller with the same key when
    /// the caller that started the read gave up before it ended.
    finished: Mutex<Option<(ReadKey, ZerobusResult<ResolvedTls>)>>,
    #[cfg(test)]
    hooks: test_support::FileReadHooks,
}

/// Which read a result answers: the settings as given and, on a gRPC channel
/// source, the channel generation the read started at.
type ReadKey = (SettingsInputs, Option<u64>);

impl FileRead {
    /// Claims the read, unless one is in flight.
    fn start(self: &Arc<Self>) -> Option<Arc<FileReadClaim>> {
        self.in_flight
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .ok()
            .map(|_| Arc::new(FileReadClaim(Arc::clone(self))))
    }

    /// Waits until no read is in flight.
    async fn wait(&self) {
        let done = self.done.notified();
        tokio::pin!(done);
        done.as_mut().enable();
        if self.in_flight.load(Ordering::Acquire) {
            #[cfg(test)]
            self.hooks.waiting.notify_one();
            done.await;
        }
    }

    /// Reads the files of `settings` on a blocking thread, which holds its own
    /// copy of `claim` until the read ends.
    ///
    /// The read leaves its result in `finished`, so on a volume slower than the
    /// attempt timeout the next caller uses it instead of starting a read that
    /// would time out too.
    async fn read(
        claim: &Arc<FileReadClaim>,
        settings: &TlsSettings,
        key: ReadKey,
    ) -> ZerobusResult<ResolvedTls> {
        if let Some(result) = claim.0.take_finished(key) {
            return result;
        }
        let read_claim = Arc::clone(claim);
        settings
            .on_blocking_thread(move |settings| {
                #[cfg(test)]
                read_claim.0.hooks.on_read();
                let resolved = settings.resolve();
                *lock(&read_claim.0.finished) = Some((key, resolved));
                drop(read_claim);
            })
            .await?;
        claim.0.take_finished(key).unwrap_or_else(|| {
            Err(ZerobusError::ChannelCreationError(
                "reading the TLS files did not finish".to_string(),
            ))
        })
    }

    /// Takes the result of the last read if it answers `key`, and drops it
    /// otherwise. Only the caller holding the claim calls this.
    fn take_finished(&self, key: ReadKey) -> Option<ZerobusResult<ResolvedTls>> {
        lock(&self.finished)
            .take()
            .filter(|(read_key, _)| *read_key == key)
            .map(|(_, result)| result)
    }

    /// Resolves `settings`, reading their files on a blocking thread. A caller
    /// that finds a read in flight waits for it to end, then uses its result if
    /// the caller that started it gave up, or reads the files itself.
    #[cfg(any(feature = "arrow-flight", test))]
    pub(crate) async fn resolve(
        self: &Arc<Self>,
        settings: &TlsSettings,
    ) -> ZerobusResult<ResolvedTls> {
        if !settings.reads_files() {
            return settings.resolve();
        }
        loop {
            if let Some(claim) = self.start() {
                return Self::read(&claim, settings, (settings.inputs(), None)).await;
            }
            self.wait().await;
        }
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Ends the read when the last copy is dropped. The blocking read holds one copy,
/// so a read that outlives a caller who gave up still counts as in flight, and
/// the caller holds one until it has published the channel it opened.
struct FileReadClaim(Arc<FileRead>);

impl Drop for FileReadClaim {
    fn drop(&mut self) {
        self.0.in_flight.store(false, Ordering::Release);
        self.0.done.notify_waiters();
    }
}

/// The open channels of a source.
struct Channels {
    /// The channel opened with the newest TLS settings.
    current: OpenChannel,
    /// A channel that reached the server and trusts the same servers as
    /// `current`, kept until `current` reaches the server too.
    previous: Option<OpenChannel>,
    /// Whether the switch back to `previous` was logged.
    fallback_logged: bool,
    /// Counts the changes to `current` and `previous`, so a TLS snapshot read
    /// before a change is not applied after it.
    generation: u64,
}

#[derive(Clone)]
struct OpenChannel {
    client: GrpcClient,
    tls: TlsFingerprint,
    trust: TrustFingerprint,
    /// The trust settings of the latest settings that resolved to this channel,
    /// as given, before any file is read.
    trust_inputs: TrustInputs,
    health: Arc<ChannelHealth>,
}

/// What the calls on one channel showed.
#[derive(Debug)]
struct ChannelHealth {
    failures: Arc<AtomicU64>,
    /// Whether any call got a response from the server.
    reached_server: AtomicBool,
    /// The number of the latest finished call in the source's count of failed
    /// calls, if it failed without a response. 0 if it got one, or before any
    /// call finished.
    last_failure: AtomicU64,
}

impl ChannelHealth {
    fn new(failures: Arc<AtomicU64>) -> Self {
        Self {
            failures,
            reached_server: AtomicBool::new(false),
            last_failure: AtomicU64::new(0),
        }
    }

    fn record(&self, reached_server: bool) {
        if reached_server {
            self.reached_server.store(true, Ordering::Relaxed);
            self.last_failure.store(0, Ordering::Relaxed);
        } else {
            let failure = self.failures.fetch_add(1, Ordering::Relaxed) + 1;
            self.last_failure.store(failure, Ordering::Relaxed);
        }
    }

    fn reached_server(&self) -> bool {
        self.reached_server.load(Ordering::Relaxed)
    }

    fn last_failure(&self) -> u64 {
        self.last_failure.load(Ordering::Relaxed)
    }
}

/// A channel that records whether each call got a response from the server.
///
/// A gRPC response with an error status still counts: the server answered, so
/// the TLS handshake worked. Under TLS 1.3 the server checks the client
/// certificate after the client considers the handshake done, so connecting
/// alone doesn't show that the server accepts the certificate. The first call does.
#[derive(Clone, Debug)]
pub(crate) struct TrackedChannel {
    channel: Channel,
    health: Arc<ChannelHealth>,
}

/// How far one attempt's request got. The attempt attaches a shared copy to its
/// request. `TrackedChannel` sets `sent` when the call is submitted and `answered`
/// when a gRPC response arrives.
#[derive(Debug, Default)]
pub(crate) struct AttemptProgress {
    sent: AtomicBool,
    answered: AtomicBool,
}

impl AttemptProgress {
    pub(crate) fn sent(&self) -> bool {
        self.sent.load(Ordering::Relaxed)
    }

    pub(crate) fn answered(&self) -> bool {
        self.answered.load(Ordering::Relaxed)
    }

    fn is_unanswered(&self) -> bool {
        self.sent() && !self.answered()
    }
}

/// Reports that an attempt on a channel timed out before the server answered.
/// Only an attempt's own timeout calls this: a call dropped by its caller says
/// nothing about the channel.
#[derive(Debug)]
pub(crate) struct ChannelTimeout(Arc<ChannelHealth>);

impl ChannelTimeout {
    /// Records a failed attempt on the channel if its request was sent and no
    /// gRPC response came back.
    pub(crate) fn record_timeout(&self, progress: &AttemptProgress) {
        if progress.is_unanswered() {
            self.0.record(false);
        }
    }

    /// Runs one attempt on the channel, bounded by `timeout_ms`. If the attempt
    /// times out, the channel records a failure only when the request was sent
    /// and unanswered, and the attempt fails with a deadline error.
    pub(crate) async fn bounded<T>(
        &self,
        timeout_ms: u64,
        progress: &AttemptProgress,
        attempt: impl Future<Output = ZerobusResult<T>>,
    ) -> ZerobusResult<T> {
        match tokio::time::timeout(Duration::from_millis(timeout_ms), attempt).await {
            Ok(result) => result,
            Err(_) => {
                self.record_timeout(progress);
                Err(ZerobusError::CreateStreamError(
                    GrpcStatus::deadline_exceeded("Stream creation timed out"),
                ))
            }
        }
    }
}

/// Whether `response` came from the gRPC server, rather than from a proxy or an
/// error page in front of it. A gRPC server answers with HTTP 200 and puts any
/// error in the status trailers.
fn is_grpc_response(response: &http::Response<Body>) -> bool {
    response.status() == http::StatusCode::OK
        && response
            .headers()
            .get(http::header::CONTENT_TYPE)
            .is_some_and(|value| value.as_bytes().starts_with(b"application/grpc"))
}

impl Service<http::Request<Body>> for TrackedChannel {
    type Response = http::Response<Body>;
    type Error = tonic::transport::Error;
    type Future = BoxFuture<Self::Response, Self::Error>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.channel.poll_ready(cx)
    }

    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        // Tonic calls this only once the channel has a free slot, so a request that
        // waits for one is not marked sent.
        let progress = request.extensions().get::<Arc<AttemptProgress>>().cloned();
        if let Some(progress) = &progress {
            progress.sent.store(true, Ordering::Relaxed);
        }
        let response = self.channel.call(request);
        let health = Arc::clone(&self.health);
        Box::pin(async move {
            let response = response.await;
            let answered = response.as_ref().is_ok_and(is_grpc_response);
            if let (Some(progress), true) = (&progress, answered) {
                progress.answered.store(true, Ordering::Relaxed);
            }
            health.record(answered);
            response
        })
    }
}

impl Channels {
    /// Drops the previous channel once the current one reached the server.
    fn retire_previous(&mut self) {
        if self.previous.is_some() && self.current.health.reached_server() {
            info!("The gRPC channel with the new TLS settings reached the server; dropping the previous channel");
            self.previous = None;
            self.generation += 1;
        }
    }

    /// Returns the current channel, unless it failed more recently than the
    /// previous one. While both fail, the two take turns.
    fn choose(&mut self) -> OpenChannel {
        self.retire_previous();
        if let Some(previous) = &self.previous {
            if self.current.health.last_failure() > previous.health.last_failure() {
                if !self.fallback_logged {
                    warn!("The gRPC channel with the new TLS settings failed before reaching the server; using the previous channel until the TLS settings change or the previous channel fails too");
                    self.fallback_logged = true;
                }
                return previous.clone();
            }
        }
        self.current.clone()
    }

    /// Returns a channel for the TLS material `tls`, if one is open, and records
    /// that settings with `inputs` resolve to it.
    fn reuse(&mut self, tls: TlsFingerprint, inputs: TrustInputs) -> Option<OpenChannel> {
        // Settings that go back to the older material after the current channel
        // reached the server get a new channel, and the working one stays as the
        // fallback.
        self.retire_previous();
        if self.current.tls != tls {
            if self.previous.as_ref()?.tls != tls {
                return None;
            }
            // The settings went back to the material of the channel that reached the server.
            self.current = self.previous.take()?;
            self.generation += 1;
        }
        self.current.trust_inputs = inputs;
        Some(self.choose())
    }

    /// Makes `opened` the current channel, unless the current one already has
    /// the same material.
    fn replace(&mut self, opened: OpenChannel) -> OpenChannel {
        if self.current.tls != opened.tls {
            info!("TLS settings changed; opened a new gRPC channel");
            let replaced = std::mem::replace(&mut self.current, opened);
            if replaced.health.reached_server() {
                self.previous = Some(replaced);
            }
            // Falling back across a change to the trusted CAs or the domain name
            // would accept a server certificate that the new settings reject.
            if self
                .previous
                .as_ref()
                .is_some_and(|previous| previous.trust != self.current.trust)
            {
                self.previous = None;
            }
            self.generation += 1;
            self.fallback_logged = false;
        }
        self.choose()
    }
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
            failures: Arc::new(AtomicU64::new(0)),
            channels: Mutex::new(None),
            file_read: Arc::default(),
        }
    }

    /// Makes every channel this source opens send an HTTP/2 PING after
    /// `interval` without a received frame, only while a call is in flight, and
    /// close the connection if the reply takes longer than `timeout`.
    pub(crate) fn with_keepalive(mut self, interval: Duration, timeout: Duration) -> Self {
        self.keepalive = Some((interval, timeout));
        self
    }

    /// Returns the channel for the next stream, recovery or unary attempt, and
    /// the handle that reports the attempt's own timeout on it. Report a timeout
    /// only for the attempt's own deadline, not when the caller cancels.
    ///
    /// The first call opens the channel and returns any error. Later calls read
    /// the TLS settings again and open a new channel if they changed. If the
    /// settings can't be read or applied at that point, the current channel is
    /// kept, so a broken rotation doesn't take down a channel that still works,
    /// unless the new settings change the CA certificates, native roots or domain
    /// name: then the call fails with the error.
    /// While another call reads the certificate files, a call whose settings
    /// trust the same servers as the current channel takes the channel there is
    /// without reading them. The first call, and a call whose CA certificates,
    /// native roots or domain name changed, wait for that read.
    pub(crate) async fn client(&self) -> ZerobusResult<(GrpcClient, ChannelTimeout)> {
        self.acquire()
            .await
            .map(|open| (open.client, ChannelTimeout(open.health)))
    }

    async fn acquire(&self) -> ZerobusResult<OpenChannel> {
        match self.open_if_changed().await {
            Ok(open) => Ok(open),
            Err((err, new_trust)) => match self.choose_unless_trust_changed(new_trust) {
                Some(open) => {
                    warn!(error = %err, "Keeping the current gRPC channel: cannot use the current TLS settings");
                    Ok(open)
                }
                None => Err(err),
            },
        }
    }

    /// Chooses a channel to keep after a failed lookup, unless the failed settings
    /// trust other servers than the current channel, so that a removed CA isn't
    /// trusted again.
    fn choose_unless_trust_changed(&self, new_trust: NewTrust) -> Option<OpenChannel> {
        self.lock()
            .as_mut()
            .filter(|channels| match new_trust {
                NewTrust::Unknown => true,
                NewTrust::Inputs(inputs) => channels.current.trust_inputs == inputs,
                NewTrust::Resolved(trust) => channels.current.trust == trust,
            })
            .map(Channels::choose)
    }

    /// Chooses a channel, if the current one was opened with trust settings
    /// `inputs`.
    fn choose_trusting(&self, inputs: TrustInputs) -> Option<OpenChannel> {
        self.lock()
            .as_mut()
            .filter(|channels| channels.current.trust_inputs == inputs)
            .map(Channels::choose)
    }

    /// Resolves `settings`, reading their files on a blocking thread. Returns
    /// `None` without reading while another read of this source is in flight;
    /// otherwise the claim, if any, ends the read once the caller drops it.
    async fn resolve(
        &self,
        settings: &TlsSettings,
        generation: Option<u64>,
    ) -> ZerobusResult<Option<(ResolvedTls, Option<Arc<FileReadClaim>>)>> {
        if !settings.reads_files() {
            return settings.resolve().map(|resolved| Some((resolved, None)));
        }
        let Some(claim) = self.file_read.start() else {
            return Ok(None);
        };
        let resolved = FileRead::read(&claim, settings, (settings.inputs(), generation)).await?;
        Ok(Some((resolved, Some(claim))))
    }

    // The settings are read before taking the lock, so a slow certificate
    // volume doesn't hold up other streams that share this source.
    // A call that publishes a channel while this one reads the files makes the
    // snapshot stale, so the files are read again.
    async fn open_if_changed(&self) -> Result<OpenChannel, (ZerobusError, NewTrust)> {
        loop {
            let mut seen = self.lock().as_ref().map(|channels| channels.generation);
            let settings = self
                .tls_config
                .tls_settings()
                .map_err(|err| (err, NewTrust::Unknown))?;
            let inputs = settings.trust_inputs();
            // Another call is reading the files. Its channel stands in only for
            // settings that trust the same servers, so a trust change the caller
            // already has isn't skipped while the read stalls.
            let Some((resolved, _claim)) = self
                .resolve(&settings, seen)
                .await
                .map_err(|err| (err, NewTrust::Inputs(inputs)))?
            else {
                if let Some(open) = self.choose_trusting(inputs) {
                    return Ok(open);
                }
                self.file_read.wait().await;
                if let Some(open) = self.choose_trusting(inputs) {
                    return Ok(open);
                }
                continue;
            };
            let tls = resolved.fingerprint();
            {
                let mut channels = self.lock();
                if let Some(channels) = channels.as_mut() {
                    if Some(channels.generation) != seen {
                        continue;
                    }
                    if let Some(open) = channels.reuse(tls, inputs) {
                        return Ok(open);
                    }
                    // A channel that `reuse` retired doesn't make this read stale.
                    seen = Some(channels.generation);
                }
            }

            let opened = self
                .open(&resolved, tls, inputs)
                .map_err(|err| (err, NewTrust::Resolved(resolved.trust_fingerprint())))?;
            let mut channels = self.lock();
            if let Some(channels) = channels.as_mut() {
                if Some(channels.generation) != seen {
                    continue;
                }
                return Ok(channels.replace(opened));
            }
            *channels = Some(Channels {
                current: opened.clone(),
                previous: None,
                fallback_logged: false,
                generation: 0,
            });
            return Ok(opened);
        }
    }

    fn lock(&self) -> MutexGuard<'_, Option<Channels>> {
        self.channels.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn open(
        &self,
        resolved: &ResolvedTls,
        tls: TlsFingerprint,
        trust_inputs: TrustInputs,
    ) -> ZerobusResult<OpenChannel> {
        let mut endpoint = base_endpoint(&self.endpoint, &self.sdk_identifier)?;
        if let Some((interval, timeout)) = self.keepalive {
            endpoint = endpoint
                .http2_keep_alive_interval(interval)
                .keep_alive_timeout(timeout)
                .keep_alive_while_idle(false);
        }
        let endpoint = resolved.apply(endpoint)?;
        let host = endpoint.uri().host().unwrap_or_default().to_string();
        let proxy_connector = proxy::resolve_connector(&host, self.connector_factory.as_ref())?;
        let channel = match proxy_connector {
            Some(pc) => endpoint.connect_with_connector_lazy(pc),
            None => endpoint.connect_lazy(),
        };

        let health = Arc::new(ChannelHealth::new(Arc::clone(&self.failures)));
        let tracked = TrackedChannel {
            channel,
            health: Arc::clone(&health),
        };
        Ok(OpenChannel {
            client: ZerobusClient::new(tracked)
                .max_decoding_message_size(usize::MAX)
                .max_encoding_message_size(usize::MAX),
            tls,
            trust: resolved.trust_fingerprint(),
            trust_inputs,
            health,
        })
    }
}

/// What a failed channel lookup knows about which servers the new settings trust.
#[derive(Clone, Copy)]
enum NewTrust {
    /// The settings couldn't be produced.
    Unknown,
    /// The settings as given; their files couldn't be read.
    Inputs(TrustInputs),
    /// The settings were read, but no channel could be opened with them.
    Resolved(TrustFingerprint),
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
impl GrpcChannelSource {
    /// Records that the current channel reached the server, without a call.
    pub(crate) async fn mark_current_reached_for_test(&self) {
        let open = self.acquire().await.unwrap();
        open.health.record(true);
    }

    /// The TLS fingerprint of the channel a call would get now.
    pub(crate) async fn next_channel_fingerprint_for_test(&self) -> TlsFingerprint {
        self.acquire().await.unwrap().tls
    }

    /// Makes the next file read stall until the returned sender sends or is
    /// dropped. The receiver resolves once the read has started.
    pub(crate) fn stall_next_file_read_for_test(
        &self,
    ) -> (
        tokio::sync::oneshot::Receiver<()>,
        std::sync::mpsc::Sender<()>,
    ) {
        self.file_read.stall_next_for_test()
    }

    /// How many file reads this source started.
    pub(crate) fn file_reads_for_test(&self) -> usize {
        self.file_read.reads_for_test()
    }
}

#[cfg(test)]
impl FileRead {
    /// Makes the next read stall until the returned sender sends or is dropped.
    /// The receiver resolves once the read has started.
    pub(crate) fn stall_next_for_test(
        &self,
    ) -> (
        tokio::sync::oneshot::Receiver<()>,
        std::sync::mpsc::Sender<()>,
    ) {
        self.hooks.stall_next()
    }

    /// How many reads started.
    pub(crate) fn reads_for_test(&self) -> usize {
        self.hooks.reads.load(Ordering::SeqCst)
    }

    /// Resolves once a caller has started waiting for a read in flight.
    pub(crate) async fn waiting_for_test(&self) {
        self.hooks.waiting.notified().await;
    }
}

/// Helpers for tests that rotate TLS settings and stall calls.
#[cfg(test)]
pub(crate) mod test_support {
    use std::collections::HashMap;
    use std::sync::atomic::AtomicUsize;
    use std::sync::Mutex;

    use super::*;
    use crate::proxy::ConnectorFactory;
    use crate::{HeadersProvider, TlsSettings};

    type OnRead = Box<dyn FnOnce() + Send>;

    /// Counts the file reads of a source and can stall the next one.
    #[derive(Default)]
    pub(crate) struct FileReadHooks {
        pub(crate) reads: AtomicUsize,
        stall: Mutex<Option<ReadStall>>,
        /// Notified when a caller starts waiting for a read in flight.
        pub(super) waiting: Notify,
    }

    type ReadStall = (
        tokio::sync::oneshot::Sender<()>,
        std::sync::mpsc::Receiver<()>,
    );

    impl FileReadHooks {
        pub(super) fn stall_next(
            &self,
        ) -> (
            tokio::sync::oneshot::Receiver<()>,
            std::sync::mpsc::Sender<()>,
        ) {
            let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
            let (release_tx, release_rx) = std::sync::mpsc::channel();
            *self.stall.lock().unwrap() = Some((entered_tx, release_rx));
            (entered_rx, release_tx)
        }

        /// Runs on the blocking thread, before the files are read.
        pub(super) fn on_read(&self) {
            self.reads.fetch_add(1, Ordering::SeqCst);
            let stall = self.stall.lock().unwrap().take();
            if let Some((entered, release)) = stall {
                let _ = entered.send(());
                let _ = release.recv();
            }
        }
    }

    /// Fails the test if `future` doesn't finish within a minute. Only a hang
    /// takes that long.
    pub(crate) async fn watchdog<T>(future: impl Future<Output = T>) -> T {
        tokio::time::timeout(Duration::from_secs(60), future)
            .await
            .expect("hung")
    }

    /// Settings that read a CA file, which the system roots make optional, so
    /// any content applies.
    pub(crate) fn file_settings() -> (tempfile::TempDir, TlsSettings) {
        let dir = tempfile::tempdir().unwrap();
        let ca = dir.path().join("ca.pem");
        std::fs::write(&ca, "not a certificate").unwrap();
        let settings = TlsSettings::new().with_ca_certificate_file(ca);
        (dir, settings)
    }

    /// Returns whatever settings the test last set, and counts the calls. A
    /// hook set with `on_next_read` runs right after the next read.
    pub(crate) struct SwitchableTlsConfig {
        settings: Mutex<ZerobusResult<TlsSettings>>,
        pub(crate) calls: AtomicUsize,
        on_read: Mutex<Option<OnRead>>,
    }

    impl SwitchableTlsConfig {
        pub(crate) fn new(settings: TlsSettings) -> Arc<Self> {
            Arc::new(Self {
                settings: Mutex::new(Ok(settings)),
                calls: AtomicUsize::new(0),
                on_read: Mutex::new(None),
            })
        }

        pub(crate) fn set(&self, settings: ZerobusResult<TlsSettings>) {
            *self.settings.lock().unwrap() = settings;
        }

        pub(crate) fn on_next_read(&self, hook: impl FnOnce() + Send + 'static) {
            *self.on_read.lock().unwrap() = Some(Box::new(hook));
        }
    }

    impl TlsConfig for SwitchableTlsConfig {
        fn tls_settings(&self) -> ZerobusResult<TlsSettings> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            let settings = self.settings.lock().unwrap().clone();
            let hook = self.on_read.lock().unwrap().take();
            if let Some(hook) = hook {
                hook();
            }
            settings
        }
    }

    pub(crate) struct ReadyHeaders;

    #[async_trait::async_trait]
    impl HeadersProvider for ReadyHeaders {
        async fn get_headers(&self) -> ZerobusResult<HashMap<&'static str, String>> {
            Ok(HashMap::new())
        }
    }

    pub(crate) struct StalledHeaders;

    #[async_trait::async_trait]
    impl HeadersProvider for StalledHeaders {
        async fn get_headers(&self) -> ZerobusResult<HashMap<&'static str, String>> {
            std::future::pending().await
        }
    }

    /// A listener that is bound but never accepts, so a connection to it stalls in
    /// the TLS handshake. The test keeps it alive for as long as it needs the stall.
    pub(crate) fn stalled_endpoint() -> (std::net::TcpListener, String) {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!(
            "https://127.0.0.1:{}",
            listener.local_addr().unwrap().port()
        );
        (listener, endpoint)
    }

    /// Whether `err` is the deadline error of a unary or stream attempt.
    pub(crate) fn is_deadline(err: &ZerobusError) -> bool {
        matches!(
            err,
            ZerobusError::UnaryIngestError(status) | ZerobusError::CreateStreamError(status)
                if status.code() == crate::GrpcCode::DeadlineExceeded
        )
    }

    /// A source whose previous channel reached the server, rotated to a new
    /// client identity whose channel has not. Returns the source, the settings,
    /// and the two fingerprints.
    pub(crate) async fn rotated_source(
        endpoint: &str,
    ) -> (
        Arc<GrpcChannelSource>,
        Arc<SwitchableTlsConfig>,
        TlsFingerprint,
        TlsFingerprint,
    ) {
        let tls = SwitchableTlsConfig::new(TlsSettings::new().with_test_identity(1));
        // A direct connection, so an environment proxy cannot answer for the stalled endpoint.
        let direct: ConnectorFactory = Arc::new(|_: &str| None);
        let source = Arc::new(GrpcChannelSource::new(
            endpoint.to_string(),
            Arc::from(crate::DEFAULT_SDK_IDENTIFIER),
            Arc::clone(&tls) as Arc<dyn TlsConfig>,
            Some(direct),
        ));
        let previous = source.next_channel_fingerprint_for_test().await;
        source.mark_current_reached_for_test().await;
        tls.set(Ok(TlsSettings::new().with_test_identity(2)));
        let rotated = source.next_channel_fingerprint_for_test().await;
        assert_ne!(previous, rotated);
        (source, tls, previous, rotated)
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::test_support::{file_settings, watchdog, SwitchableTlsConfig};
    use super::*;

    /// Answers every call with a gRPC error status, as the server does when it
    /// rejects a request.
    #[derive(Clone)]
    struct RejectingServer;

    impl tonic::server::NamedService for RejectingServer {
        const NAME: &'static str = "zerobus.test.Rejecting";
    }

    impl Service<http::Request<Body>> for RejectingServer {
        type Response = http::Response<Body>;
        type Error = std::convert::Infallible;
        type Future = BoxFuture<Self::Response, Self::Error>;

        fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, _request: http::Request<Body>) -> Self::Future {
            Box::pin(async {
                Ok(tonic::Status::permission_denied("rejected by the test server").into_http())
            })
        }
    }

    /// Starts a plaintext gRPC server on a free local port and returns its URL.
    async fn serve_rejecting_server() -> String {
        let addr = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap();
        tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(RejectingServer)
                .serve(addr),
        );
        while std::net::TcpStream::connect(addr).is_err() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        format!("http://{addr}")
    }

    /// A local URL with nothing listening on it, so a connection to it is refused.
    fn unused_local_url() -> String {
        let addr = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap();
        format!("http://{addr}")
    }

    /// Makes one call on `channel`, waiting until it is ready first.
    async fn call_channel(
        channel: &mut TrackedChannel,
        uri: String,
    ) -> Result<http::Response<Body>, tonic::transport::Error> {
        std::future::poll_fn(|cx| channel.poll_ready(cx)).await?;
        channel
            .call(http::Request::post(uri).body(Body::empty()).unwrap())
            .await
    }

    #[tokio::test]
    async fn a_trust_change_waits_for_the_read_in_flight_instead_of_taking_the_old_channel() {
        let (_dir, settings) = file_settings();
        let tls = SwitchableTlsConfig::new(settings.clone());
        let source = Arc::new(source(Arc::clone(&tls)));
        let open = source.acquire().await.unwrap();

        let (entered, release) = source.stall_next_file_read_for_test();
        let stalled = tokio::spawn({
            let source = Arc::clone(&source);
            async move { source.acquire().await.map(|open| open.tls) }
        });
        watchdog(entered).await.unwrap();

        // The CA file stays the same; the domain name, known without a read, changes.
        tls.set(Ok(settings.with_domain_name("other.example.com")));
        let changed = tokio::spawn({
            let source = Arc::clone(&source);
            async move { source.acquire().await.map(|open| open.trust) }
        });
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
        assert!(
            !changed.is_finished(),
            "a call with new trust settings must not take the channel opened with the old ones"
        );

        release.send(()).unwrap();
        assert_eq!(watchdog(stalled).await.unwrap().unwrap(), open.tls);
        assert_ne!(watchdog(changed).await.unwrap().unwrap(), open.trust);
        assert_eq!(source.file_reads_for_test(), 3);
    }

    #[tokio::test]
    async fn a_resolve_that_finds_a_read_in_flight_waits_and_uses_its_result() {
        let (_dir, settings) = file_settings();
        let file_read = Arc::new(FileRead::default());
        let (entered, release) = file_read.stall_next_for_test();
        let first = tokio::spawn({
            let (file_read, settings) = (Arc::clone(&file_read), settings.clone());
            async move { file_read.resolve(&settings).await.map(|_| ()) }
        });
        watchdog(entered).await.unwrap();
        // The first caller gives up, as an attempt that times out does.
        first.abort();
        let _ = first.await;

        // A second read, if one started now, would stall here and say so.
        let (second_read, release_second) = file_read.stall_next_for_test();
        let second = tokio::spawn({
            let file_read = Arc::clone(&file_read);
            async move { file_read.resolve(&settings).await.map(|_| ()) }
        });
        let waited = watchdog(async {
            tokio::select! {
                () = file_read.waiting_for_test() => true,
                _ = second_read => false,
            }
        })
        .await;
        assert!(waited, "a second read started while one was in flight");

        release.send(()).unwrap();
        drop(release_second);
        watchdog(second).await.unwrap().unwrap();
        assert_eq!(
            file_read.reads_for_test(),
            1,
            "the read whose caller gave up must be used, not read again"
        );
    }

    #[tokio::test]
    async fn a_read_whose_caller_gave_up_is_used_by_the_next_call() {
        let (_dir, settings) = file_settings();
        let source = Arc::new(source(SwitchableTlsConfig::new(settings)));

        let (entered, release) = source.stall_next_file_read_for_test();
        let first_open = tokio::spawn({
            let source = Arc::clone(&source);
            async move { source.acquire().await.map(|_| ()) }
        });
        watchdog(entered).await.unwrap();
        // The first open times out while its read stalls, as on a slow volume.
        first_open.abort();
        let _ = first_open.await;
        release.send(()).unwrap();
        watchdog(source.file_read.wait()).await;

        // On a volume this slow, a new read would time out again.
        let (_second_read, _release_second) = source.stall_next_file_read_for_test();
        watchdog(source.acquire()).await.unwrap();
        assert_eq!(source.file_reads_for_test(), 1);
    }

    #[tokio::test]
    async fn a_read_whose_caller_gave_up_is_dropped_once_another_channel_was_opened() {
        let (_dir, settings) = file_settings();
        let tls = SwitchableTlsConfig::new(settings.clone());
        let source = Arc::new(source(Arc::clone(&tls)));
        source.acquire().await.unwrap();

        let (entered, release) = source.stall_next_file_read_for_test();
        let caller = tokio::spawn({
            let source = Arc::clone(&source);
            async move { source.acquire().await.map(|_| ()) }
        });
        watchdog(entered).await.unwrap();
        caller.abort();
        let _ = caller.await;
        // Settings without files open a channel while the read stalls, so the
        // stalled read's snapshot is older than the channel in use.
        tls.set(Ok(TlsSettings::new()));
        source.acquire().await.unwrap();
        release.send(()).unwrap();
        watchdog(source.file_read.wait()).await;

        tls.set(Ok(settings));
        watchdog(source.acquire()).await.unwrap();
        assert_eq!(source.file_reads_for_test(), 3);
    }

    /// Settings with client identity `id`, so changing it stands in for a
    /// rotated client certificate without needing a real one.
    fn settings_for(id: u64) -> TlsSettings {
        TlsSettings::new().with_test_identity(id)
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

    fn current_fingerprint(source: &GrpcChannelSource) -> TlsFingerprint {
        source.lock().as_ref().unwrap().current.tls
    }

    fn has_previous(source: &GrpcChannelSource) -> bool {
        source.lock().as_ref().unwrap().previous.is_some()
    }

    #[tokio::test]
    async fn client_reuses_the_channel_while_the_settings_are_unchanged() {
        let tls = SwitchableTlsConfig::new(settings_for(1));
        let source = source(Arc::clone(&tls));

        source.client().await.unwrap();
        let first = current_fingerprint(&source);
        source.client().await.unwrap();

        assert_eq!(current_fingerprint(&source), first);
        // Each call reads the settings, so a change would be noticed.
        assert_eq!(tls.calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn client_opens_a_new_channel_when_the_settings_change() {
        let tls = SwitchableTlsConfig::new(settings_for(1));
        let source = source(Arc::clone(&tls));
        source.client().await.unwrap();
        let first = current_fingerprint(&source);

        tls.set(Ok(settings_for(2)));
        source.client().await.unwrap();

        assert_ne!(current_fingerprint(&source), first);
    }

    #[tokio::test]
    async fn client_keeps_the_channel_when_the_settings_can_no_longer_be_read() {
        let tls = SwitchableTlsConfig::new(settings_for(1));
        let source = source(Arc::clone(&tls));
        source.client().await.unwrap();
        let first = current_fingerprint(&source);

        tls.set(Err(ZerobusError::InvalidArgument(
            "cannot read TLS file".to_string(),
        )));

        assert!(source.client().await.is_ok());
        assert_eq!(current_fingerprint(&source), first);
    }

    #[tokio::test]
    async fn client_keeps_the_channel_when_a_new_client_identity_cannot_be_applied() {
        let tls = SwitchableTlsConfig::new(settings_for(1));
        let source = source(Arc::clone(&tls));
        source.client().await.unwrap();
        let first = current_fingerprint(&source);

        // The same trusted servers, with a client identity that isn't PEM.
        tls.set(Ok(
            settings_for(1).with_client_identity_pem("not a certificate", "not a key")
        ));

        assert!(source.client().await.is_ok());
        assert_eq!(current_fingerprint(&source), first);
    }

    #[tokio::test]
    async fn client_keeps_the_channel_when_its_files_cannot_be_read_during_a_rotation() {
        let (dir, settings) = file_settings();
        let source = source(SwitchableTlsConfig::new(settings));
        source.client().await.unwrap();
        let first = current_fingerprint(&source);

        drop(dir);

        assert!(source.client().await.is_ok());
        assert_eq!(current_fingerprint(&source), first);
    }

    #[tokio::test]
    async fn client_fails_when_files_that_change_the_trusted_servers_cannot_be_read() {
        let tls = SwitchableTlsConfig::new(settings_for(1));
        let source = source(Arc::clone(&tls));
        source.client().await.unwrap();

        tls.set(Ok(
            settings_for(1).with_ca_certificate_file("/nonexistent/zerobus/ca.pem")
        ));

        assert!(source.client().await.is_err());
    }

    #[tokio::test]
    async fn client_fails_when_settings_that_change_the_trusted_servers_cannot_be_applied() {
        let tls = SwitchableTlsConfig::new(settings_for(1));
        let source = source(Arc::clone(&tls));
        source.client().await.unwrap();
        let first = current_fingerprint(&source);

        // Trusts no CA, so applying the settings fails, and the current channel
        // trusts servers the new settings don't.
        tls.set(Ok(TlsSettings::new().without_native_roots()));

        assert!(source.client().await.is_err());
        assert_eq!(current_fingerprint(&source), first);
    }

    /// Rotates from a channel that reached the server to one that has not been
    /// used yet, and returns the two.
    async fn rotate_from_a_working_channel(
        tls: &SwitchableTlsConfig,
        source: &GrpcChannelSource,
    ) -> (OpenChannel, OpenChannel) {
        let working = source.acquire().await.unwrap();
        working.health.record(true);

        tls.set(Ok(settings_for(2)));
        let rotated = source.acquire().await.unwrap();
        assert_ne!(
            rotated.tls, working.tls,
            "the first call after a change must try the new channel"
        );
        (working, rotated)
    }

    #[tokio::test]
    async fn client_goes_back_to_the_previous_channel_when_the_new_one_fails_first() {
        let tls = SwitchableTlsConfig::new(settings_for(1));
        let source = source(Arc::clone(&tls));
        let (working, rotated) = rotate_from_a_working_channel(&tls, &source).await;

        rotated.health.record(false);

        // The files haven't changed again, so later calls keep using the channel that works.
        for _ in 0..2 {
            let next = source.acquire().await.unwrap();
            assert_eq!(next.tls, working.tls);
            next.health.record(true);
        }
        assert_eq!(current_fingerprint(&source), rotated.tls);
    }

    #[tokio::test]
    async fn client_drops_the_previous_channel_once_the_new_one_reaches_the_server() {
        let tls = SwitchableTlsConfig::new(settings_for(1));
        let source = source(Arc::clone(&tls));
        let (_, rotated) = rotate_from_a_working_channel(&tls, &source).await;

        rotated.health.record(true);

        assert_eq!(source.acquire().await.unwrap().tls, rotated.tls);
        assert!(!has_previous(&source));
    }

    #[tokio::test]
    async fn client_tries_the_new_channel_again_when_the_previous_one_fails_too() {
        let tls = SwitchableTlsConfig::new(settings_for(1));
        let source = source(Arc::clone(&tls));
        let (working, rotated) = rotate_from_a_working_channel(&tls, &source).await;

        rotated.health.record(false);
        let fallback = source.acquire().await.unwrap();
        assert_eq!(fallback.tls, working.tls);

        // While both fail, the channel that failed longer ago goes next.
        fallback.health.record(false);
        let retried = source.acquire().await.unwrap();
        assert_eq!(retried.tls, rotated.tls);
        retried.health.record(false);
        assert_eq!(source.acquire().await.unwrap().tls, working.tls);
    }

    #[tokio::test]
    async fn client_reuses_the_previous_channel_when_the_settings_change_back() {
        let tls = SwitchableTlsConfig::new(settings_for(1));
        let source = source(Arc::clone(&tls));
        let (working, _) = rotate_from_a_working_channel(&tls, &source).await;

        tls.set(Ok(settings_for(1)));

        assert_eq!(source.acquire().await.unwrap().tls, working.tls);
        assert_eq!(current_fingerprint(&source), working.tls);
        assert!(!has_previous(&source));
    }

    #[tokio::test]
    async fn client_keeps_no_fallback_across_a_change_to_the_trusted_servers() {
        let tls = SwitchableTlsConfig::new(settings_for(1));
        let source = source(Arc::clone(&tls));
        let working = source.acquire().await.unwrap();
        working.health.record(true);

        // A new CA file, native roots setting or domain name changes what the
        // channel trusts, like the domain name here.
        tls.set(Ok(settings_for(1).with_domain_name("other.example.com")));
        let rotated = source.acquire().await.unwrap();
        rotated.health.record(false);

        assert!(!has_previous(&source));
        assert_eq!(source.acquire().await.unwrap().tls, rotated.tls);
    }

    #[tokio::test]
    async fn a_change_to_the_trusted_servers_drops_an_earlier_fallback() {
        let tls = SwitchableTlsConfig::new(settings_for(1));
        let source = source(Arc::clone(&tls));
        let (_, rotated) = rotate_from_a_working_channel(&tls, &source).await;
        rotated.health.record(false);
        assert!(has_previous(&source));

        tls.set(Ok(settings_for(2).with_domain_name("other.example.com")));
        let retrusted = source.acquire().await.unwrap();
        retrusted.health.record(false);

        assert!(!has_previous(&source));
        assert_eq!(source.acquire().await.unwrap().tls, retrusted.tls);
    }

    #[tokio::test]
    async fn client_keeps_the_new_channel_when_the_settings_change_back_after_it_reached_the_server(
    ) {
        let tls = SwitchableTlsConfig::new(settings_for(1));
        let source = source(Arc::clone(&tls));
        let (working, rotated) = rotate_from_a_working_channel(&tls, &source).await;
        rotated.health.record(true);

        tls.set(Ok(settings_for(1)));
        let reverted = source.acquire().await.unwrap();

        assert_eq!(reverted.tls, working.tls);
        assert!(
            !Arc::ptr_eq(&reverted.health, &working.health),
            "going back to the old files must open a new channel"
        );
        let fallback = source.lock().as_ref().unwrap().previous.clone().unwrap();
        assert!(Arc::ptr_eq(&fallback.health, &rotated.health));
    }

    #[tokio::test]
    async fn a_source_with_a_channel_does_not_read_again_while_a_read_stalls() {
        let (_dir, settings) = file_settings();
        let tls = SwitchableTlsConfig::new(settings);
        let source = Arc::new(source(Arc::clone(&tls)));
        let open = source.acquire().await.unwrap();

        let (entered, release) = source.stall_next_file_read_for_test();
        let stalled = tokio::spawn({
            let source = Arc::clone(&source);
            async move { source.acquire().await.map(|open| open.tls) }
        });
        watchdog(entered).await.unwrap();

        assert_eq!(watchdog(source.acquire()).await.unwrap().tls, open.tls);
        assert_eq!(source.file_reads_for_test(), 2);

        release.send(()).unwrap();
        assert_eq!(watchdog(stalled).await.unwrap().unwrap(), open.tls);
        assert_eq!(source.file_reads_for_test(), 2);
    }

    #[tokio::test]
    async fn the_first_open_waits_for_the_read_in_flight_instead_of_reading_again() {
        let (_dir, settings) = file_settings();
        let source = Arc::new(source(SwitchableTlsConfig::new(settings)));
        let acquire = |source: &Arc<GrpcChannelSource>| {
            let source = Arc::clone(source);
            tokio::spawn(async move { source.acquire().await.map(|open| open.tls) })
        };

        let (entered, release) = source.stall_next_file_read_for_test();
        let first = acquire(&source);
        watchdog(entered).await.unwrap();
        let second = acquire(&source);
        tokio::task::yield_now().await;

        release.send(()).unwrap();
        let first = watchdog(first).await.unwrap().unwrap();
        let second = watchdog(second).await.unwrap().unwrap();
        assert_eq!(first, second);
        assert_eq!(source.file_reads_for_test(), 1);
    }

    #[tokio::test]
    async fn a_read_that_outlives_its_caller_still_blocks_a_second_read() {
        let (_dir, settings) = file_settings();
        let source = Arc::new(source(SwitchableTlsConfig::new(settings)));
        let open = source.acquire().await.unwrap();

        let (entered, release) = source.stall_next_file_read_for_test();
        let caller = tokio::spawn({
            let source = Arc::clone(&source);
            async move { source.acquire().await.map(|_| ()) }
        });
        watchdog(entered).await.unwrap();
        // The caller gives up, as an attempt that times out does.
        caller.abort();
        let _ = caller.await;

        assert_eq!(watchdog(source.acquire()).await.unwrap().tls, open.tls);
        assert_eq!(source.file_reads_for_test(), 2);
        drop(release);
    }

    #[tokio::test]
    async fn client_keeps_the_working_channel_across_more_than_one_failed_rotation() {
        let tls = SwitchableTlsConfig::new(settings_for(1));
        let source = source(Arc::clone(&tls));
        let (working, rotated) = rotate_from_a_working_channel(&tls, &source).await;
        rotated.health.record(false);

        tls.set(Ok(settings_for(3)));
        let rotated_again = source.acquire().await.unwrap();
        assert_ne!(rotated_again.tls, working.tls);
        rotated_again.health.record(false);

        assert_eq!(source.acquire().await.unwrap().tls, working.tls);
    }

    #[tokio::test]
    async fn client_keeps_no_previous_channel_that_never_reached_the_server() {
        let tls = SwitchableTlsConfig::new(settings_for(1));
        let source = source(Arc::clone(&tls));
        let never_worked = source.acquire().await.unwrap();
        never_worked.health.record(false);

        tls.set(Ok(settings_for(2)));
        let rotated = source.acquire().await.unwrap();
        rotated.health.record(false);

        assert_eq!(source.acquire().await.unwrap().tls, rotated.tls);
        assert!(!has_previous(&source));
    }

    #[tokio::test]
    async fn an_attempt_that_finishes_in_time_records_nothing() {
        let tls = SwitchableTlsConfig::new(settings_for(1));
        let source = source(Arc::clone(&tls));
        let (_, rotated) = rotate_from_a_working_channel(&tls, &source).await;

        let (_, timeout) = source.client().await.unwrap();
        let attempt = timeout
            .bounded(1_000, &AttemptProgress::default(), async { Ok(()) })
            .await;

        assert!(attempt.is_ok());
        assert_eq!(rotated.health.last_failure(), 0);
    }

    #[tokio::test]
    async fn a_call_dropped_before_a_response_leaves_the_channel_unchanged() {
        let tls = SwitchableTlsConfig::new(settings_for(1));
        let source = source(Arc::clone(&tls));
        let (_, rotated) = rotate_from_a_working_channel(&tls, &source).await;

        // Dropped without a response, as when the caller cancels stream creation.
        let mut channel = TrackedChannel {
            channel: base_endpoint(&unused_local_url(), "zerobus-test")
                .unwrap()
                .connect_lazy(),
            health: Arc::clone(&rotated.health),
        };
        std::future::poll_fn(|cx| channel.poll_ready(cx))
            .await
            .unwrap();
        drop(channel.call(http::Request::new(Body::empty())));

        assert_eq!(rotated.health.last_failure(), 0);
        assert_eq!(source.acquire().await.unwrap().tls, rotated.tls);
    }

    #[tokio::test]
    async fn client_rereads_the_settings_when_a_channel_was_published_while_they_were_read() {
        let tls = SwitchableTlsConfig::new(settings_for(1));
        let source = Arc::new(source(Arc::clone(&tls)));
        let working = source.acquire().await.unwrap();
        working.health.record(true);

        let hook_source = Arc::clone(&source);
        let hook_tls = Arc::clone(&tls);
        tls.on_next_read(move || {
            // Another call publishes the rotated channel after this call read the old settings.
            hook_tls.set(Ok(settings_for(2)));
            let settings = settings_for(2);
            let resolved = settings.resolve().unwrap();
            let opened = hook_source
                .open(&resolved, resolved.fingerprint(), settings.trust_inputs())
                .unwrap();
            hook_source.lock().as_mut().unwrap().replace(opened);
        });

        let rotated_tls = settings_for(2).resolve().unwrap().fingerprint();
        let stale_read = source.acquire().await.unwrap();

        assert_eq!(stale_read.tls, rotated_tls);
        assert_eq!(current_fingerprint(&source), rotated_tls);
        assert!(has_previous(&source));
    }

    /// After a gRPC response the attempt is answered, so a later timeout in the
    /// same attempt, such as a stalled credential invalidation, is not blamed on
    /// the channel.
    #[tokio::test]
    async fn a_timeout_after_a_grpc_response_records_nothing() {
        let health = Arc::new(ChannelHealth::new(Arc::new(AtomicU64::new(0))));
        let timeout = ChannelTimeout(Arc::clone(&health));
        let progress = AttemptProgress::default();
        progress.sent.store(true, Ordering::Relaxed);
        progress.answered.store(true, Ordering::Relaxed);

        timeout.record_timeout(&progress);

        assert_eq!(health.last_failure(), 0);
    }

    #[tokio::test]
    async fn a_request_is_marked_sent_when_called_and_answered_by_a_grpc_response() {
        let url = serve_rejecting_server().await;
        let health = Arc::new(ChannelHealth::new(Arc::new(AtomicU64::new(0))));
        let mut channel = TrackedChannel {
            channel: base_endpoint(&url, "zerobus-test").unwrap().connect_lazy(),
            health,
        };
        let progress = Arc::new(AttemptProgress::default());
        let mut request = http::Request::post(format!("{url}/zerobus.test.Rejecting/Call"))
            .body(Body::empty())
            .unwrap();
        request.extensions_mut().insert(Arc::clone(&progress));
        std::future::poll_fn(|cx| channel.poll_ready(cx))
            .await
            .unwrap();
        assert!(
            !progress.sent(),
            "readiness alone must not mark the request sent"
        );

        let response = channel.call(request);

        assert!(progress.sent());
        assert!(!progress.answered());
        response.await.unwrap();
        assert!(progress.answered());
    }

    #[tokio::test]
    async fn a_grpc_error_status_counts_as_reaching_the_server() {
        let url = serve_rejecting_server().await;
        let health = Arc::new(ChannelHealth::new(Arc::new(AtomicU64::new(0))));
        let mut channel = TrackedChannel {
            channel: base_endpoint(&url, "zerobus-test").unwrap().connect_lazy(),
            health: Arc::clone(&health),
        };

        let response = call_channel(&mut channel, format!("{url}/zerobus.test.Rejecting/Call"))
            .await
            .unwrap();

        assert_eq!(response.headers().get("grpc-status").unwrap(), "7");
        assert!(health.reached_server());
        assert_eq!(health.last_failure(), 0);
    }

    #[tokio::test]
    async fn a_failed_transport_call_does_not_count_as_reaching_the_server() {
        let url = unused_local_url();
        let health = Arc::new(ChannelHealth::new(Arc::new(AtomicU64::new(0))));
        let mut channel = TrackedChannel {
            channel: base_endpoint(&url, "zerobus-test").unwrap().connect_lazy(),
            health: Arc::clone(&health),
        };

        let result = call_channel(&mut channel, format!("{url}/zerobus.test.Rejecting/Call")).await;

        assert!(result.is_err());
        assert!(!health.reached_server());
        assert!(health.last_failure() > 0);
    }

    #[test]
    fn only_a_grpc_response_counts_as_reaching_the_server() {
        let grpc = http::Response::builder()
            .header(http::header::CONTENT_TYPE, "application/grpc")
            .body(Body::empty())
            .unwrap();
        let proxy_error = http::Response::builder()
            .status(503)
            .header(http::header::CONTENT_TYPE, "text/html")
            .body(Body::empty())
            .unwrap();
        let proxy_error_with_grpc_type = http::Response::builder()
            .status(503)
            .header(http::header::CONTENT_TYPE, "application/grpc")
            .body(Body::empty())
            .unwrap();
        let bare_error = http::Response::builder()
            .status(503)
            .body(Body::empty())
            .unwrap();

        assert!(is_grpc_response(&grpc));
        assert!(!is_grpc_response(&proxy_error));
        assert!(!is_grpc_response(&proxy_error_with_grpc_type));
        assert!(!is_grpc_response(&bare_error));
    }

    #[tokio::test]
    async fn first_client_call_reports_setup_errors() {
        let tls = SwitchableTlsConfig::new(TlsSettings::new().without_native_roots());
        let source = source(tls);

        let err = source.client().await.unwrap_err();

        assert!(matches!(err, ZerobusError::InvalidArgument(_)), "{err:?}");
        assert!(source.lock().is_none());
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
