//! Unsupported gRPC integration for version-pinned Rust callers (Beta).
//!
//! This module depends on the SDK's versions of tonic and Tower. It can change
//! without deprecation and is outside the public Rust SDK stability contract.

use std::sync::{Arc, Weak};
use std::task::{Context, Poll};

use futures::TryFutureExt;
use tokio::sync::OnceCell;
use tonic::body::Body;
use tonic::codegen::http::{Request, Response};
use tonic::codegen::{BoxFuture, StdError};
use tonic::transport::{Channel, Error};
use tower::util::{Either, MapErr};
use tower::{Service, ServiceExt};

pub use crate::grpc_channel::ChannelUse;
use crate::grpc_channel::{configure, RpcClient};
use crate::{ZerobusError, ZerobusResult, ZerobusSdk, ZerobusSdkBuilder, ZerobusStream};

/// Settings for one channel. The SDK captures both strings at build time.
#[non_exhaustive]
pub struct ChannelOptions<'a> {
    /// Normalized logical endpoint for the workspace.
    pub endpoint: &'a str,
    /// Composed SDK user agent. Apply it once when configuring the transport.
    pub user_agent: &'a str,
    /// Which RPCs should share this channel.
    pub purpose: ChannelUse,
}

/// Builds an SDK that uses the supplied service for every gRPC attempt.
///
/// The SDK captures the endpoint and user agent here. Later changes to
/// `sdk.zerobus_endpoint` do not affect the service. The factory runs on first
/// use of each channel. Return a service without blocking and do network work
/// in its readiness or call future so that the SDK can cancel it. The SDK clones
/// the service per attempt. Clones should share the channel's connection state.
///
/// The SDK caches successful setup and never falls back to a native channel.
/// From the factory, return [`ZerobusError::InvalidArgument`] for bad configuration
/// and [`ZerobusError::ChannelCreationError`] for transient failures. From the
/// service, return a `tonic::Status` with the appropriate code and details.
/// Tonic can turn an unrecognized error into a retryable `Unknown`.
///
/// Streams require full-duplex operation. Forward request and response headers
/// without waiting for either body. The SDK queues the first stream message
/// only after it receives the response headers.
///
/// The service receives credentials and records. Use a separate SDK for each
/// security context. The service owns TLS, proxy settings, keepalive and redial.
/// Preserve metadata, status details and trailers. Filter sensitive information
/// out of errors, including nested causes. Dispatch at most once per attempt.
/// The SDK handles retries and stream replay. Retrying a unary write in the
/// service can duplicate records.
///
/// Explicit SDK TLS, connector and keepalive settings conflict with this mode.
/// Authentication is still required. Recreate streams on the original SDK.
/// Arrow Flight uses a separate transport and is unavailable on this SDK.
pub fn build_with_channel_factory<F, S>(
    builder: ZerobusSdkBuilder,
    factory: F,
) -> ZerobusResult<ZerobusSdk>
where
    F: Fn(&ChannelOptions<'_>) -> ZerobusResult<S> + Send + Sync + 'static,
    S: Service<Request<Body>, Response = Response<Body>> + Clone + Send + Sync + 'static,
    S::Future: Send + 'static,
    S::Error: Into<StdError> + Send + 'static,
{
    let mut sdk = builder.build_for_custom_channels()?;
    let endpoint = sdk.zerobus_endpoint.clone();
    let user_agent = Arc::clone(&sdk.sdk_identifier);
    sdk.channel_factory = Some(Arc::new(move |purpose| {
        let service = factory(&ChannelOptions {
            endpoint: &endpoint,
            user_agent: &user_agent,
            purpose,
        })?;
        Ok(SuppliedChannel(Arc::new(move |request| {
            Box::pin(
                service
                    .clone()
                    .oneshot(request)
                    .map_err(|error| ChannelError(error.into())),
            )
        })))
    }));
    Ok(sdk)
}

// Tonic's generated readiness check flattens poll_ready errors to Unknown.
// Return a future immediately and use oneshot to wait for readiness and call
// the same clone. Tonic can then recover the original status and RetryInfo.
type ResponseFuture = BoxFuture<Response<Body>, ChannelError>;

#[derive(Clone)]
pub(crate) struct SuppliedChannel(Arc<dyn Fn(Request<Body>) -> ResponseFuture + Send + Sync>);

impl Service<Request<Body>> for SuppliedChannel {
    type Response = Response<Body>;
    type Error = ChannelError;
    type Future = ResponseFuture;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: Request<Body>) -> Self::Future {
        (self.0)(request)
    }
}

impl std::fmt::Debug for SuppliedChannel {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SuppliedChannel").finish_non_exhaustive()
    }
}

// A concrete error keeps the supervisor future Send. Return the original
// boxed error so tonic can downcast it without stripping status details.
pub(crate) struct ChannelError(StdError);

impl From<ChannelError> for StdError {
    fn from(error: ChannelError) -> Self {
        error.0
    }
}

// Feature unification must keep native clients usable without boxing their RPCs.
pub(crate) type RpcChannel = Either<MapErr<Channel, fn(Error) -> ChannelError>, SuppliedChannel>;

pub(crate) fn native(channel: Channel) -> RpcChannel {
    Either::Left(MapErr::new(channel, |error| ChannelError(error.into())))
}

type BuildChannel = dyn Fn(ChannelUse) -> ZerobusResult<SuppliedChannel> + Send + Sync;
pub(crate) type Factory = Arc<BuildChannel>;
pub(crate) type Origin = Weak<BuildChannel>;

pub(crate) struct CustomSource {
    factory: Factory,
    purpose: ChannelUse,
    client: OnceCell<RpcClient>,
}

impl CustomSource {
    pub(crate) fn new(factory: Factory, purpose: ChannelUse) -> Self {
        Self {
            factory,
            purpose,
            client: OnceCell::new(),
        }
    }

    pub(crate) fn origin(&self) -> Origin {
        Arc::downgrade(&self.factory)
    }

    pub(crate) async fn client(&self) -> ZerobusResult<RpcClient> {
        self.client
            .get_or_try_init(|| async {
                let channel = (self.factory)(self.purpose)?;
                Ok(configure(Either::Right(channel)))
            })
            .await
            .cloned()
    }
}

// Recreation combines the original headers and pending records with the
// receiving SDK's channel. Never move them across a custom transport boundary.
pub(crate) fn validate_origin(sdk: &ZerobusSdk, stream: &ZerobusStream) -> ZerobusResult<()> {
    match (&sdk.channel_factory, &stream.channel_origin) {
        (None, None) => Ok(()),
        (Some(factory), Some(origin)) if origin.ptr_eq(&Arc::downgrade(factory)) => Ok(()),
        _ => Err(ZerobusError::InvalidArgument(
            "recreate a stream with a custom gRPC channel on its original SDK".into(),
        )),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::future::{ready, Ready};
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
    use std::time::Duration;

    use tonic::{Code, Status};
    use tonic_types::{ErrorDetails, StatusExt};

    use super::*;
    use crate::{GrpcCode, HeadersProvider, SecureTlsConfig};

    fn builder() -> ZerobusSdkBuilder {
        ZerobusSdk::builder().endpoint("logical.invalid")
    }

    #[test]
    fn invalid_settings_fail_before_calling_the_factory() {
        let unused = |_: &ChannelOptions<'_>| -> ZerobusResult<Channel> {
            panic!("factory called before validation")
        };
        for (builder, conflict) in [
            (
                builder().tls_config(Arc::new(SecureTlsConfig::new())),
                "tls_config",
            ),
            (
                builder().connector_factory(Arc::new(|_| None)),
                "connector_factory",
            ),
            #[cfg(feature = "testing")]
            (builder().no_tls(), "no_tls"),
            #[cfg(feature = "testing")]
            (
                builder().unary_keepalive(Duration::from_secs(30), Duration::from_secs(10)),
                "unary_keepalive",
            ),
            (ZerobusSdk::builder(), "endpoint"),
            (builder().application_name("bad\nname"), "application_name"),
        ] {
            assert!(
                matches!(
                    build_with_channel_factory(builder, unused),
                    Err(ZerobusError::InvalidArgument(reason)) if reason.contains(conflict)
                ),
                "expected a conflict with {conflict}"
            );
        }
        assert!(matches!(
            build_with_channel_factory(builder().endpoint("bad host"), unused),
            Err(ZerobusError::InvalidZerobusEndpointError(_))
        ));
    }

    #[tokio::test]
    async fn only_successful_setup_is_cached_and_the_service_owns_redial() {
        let attempts = Arc::new(AtomicUsize::new(0));
        let count = Arc::clone(&attempts);
        let sdk = build_with_channel_factory(builder(), move |_| {
            if count.fetch_add(1, SeqCst) == 0 {
                return Err(ZerobusError::ChannelCreationError("unavailable".into()));
            }
            Ok(Channel::from_static("http://127.0.0.1:0").connect_lazy())
        })
        .unwrap();

        let source = sdk.stream_channel_source();
        assert_eq!(attempts.load(SeqCst), 0);
        assert!(matches!(
            source.client().await,
            Err(ZerobusError::ChannelCreationError(_))
        ));
        source.client().await.unwrap().mark_stream_opened();
        let lease = source.client().await.unwrap();
        source.discard(&lease).await;
        source.client().await.unwrap();
        assert_eq!(attempts.load(SeqCst), 2);
    }

    #[derive(Default)]
    struct Headers(AtomicUsize);

    #[async_trait::async_trait]
    impl HeadersProvider for Headers {
        async fn get_headers(&self) -> ZerobusResult<HashMap<&'static str, String>> {
            Ok(HashMap::from([(
                "x-generation",
                self.0.load(SeqCst).to_string(),
            )]))
        }

        async fn invalidate(&self) {
            self.0.fetch_add(1, SeqCst);
        }
    }

    #[rstest::rstest]
    #[case(Status::unauthenticated("rejected"), GrpcCode::Unauthenticated, 2)]
    #[case(
        Status::failed_precondition("invalid"),
        GrpcCode::FailedPrecondition,
        1
    )]
    #[tokio::test]
    async fn only_auth_rejections_get_a_single_refresh(
        #[case] error: Status,
        #[case] expected: GrpcCode,
        #[case] attempts: usize,
    ) {
        let calls = Arc::new(AtomicUsize::new(0));
        let count = Arc::clone(&calls);
        let sdk = build_with_channel_factory(builder(), move |_| {
            let count = Arc::clone(&count);
            let error = error.clone();
            Ok(tower::service_fn(move |request: Request<Body>| {
                let generation = count.fetch_add(1, SeqCst);
                assert_eq!(request.headers()["x-generation"], generation.to_string());
                ready(Err::<Response<Body>, _>(error.clone()))
            }))
        })
        .unwrap();
        let client = sdk
            .unary_client_builder()
            .table("t.s.rows")
            .headers_provider(Arc::new(Headers::default()))
            .json()
            .recovery(true)
            .recovery_retries(3)
            .recovery_backoff_ms(0)
            .build()
            .await
            .unwrap();

        let error = client.ingest_record("{}".to_owned()).await.unwrap_err();
        assert!(
            matches!(error, ZerobusError::UnaryIngestError(status) if status.code() == expected)
        );
        assert_eq!(calls.load(SeqCst), attempts);
    }

    // Hold the first call in readiness. Concurrent calls get a typed rejection.
    #[derive(Clone)]
    struct Gate {
        first: Arc<AtomicBool>,
        waiting: bool,
    }

    impl Service<Request<Body>> for Gate {
        type Response = Response<Body>;
        type Error = StdError;
        type Future = Ready<Result<Self::Response, Self::Error>>;

        fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            if self.waiting || self.first.swap(false, SeqCst) {
                self.waiting = true;
                return Poll::Pending;
            }
            Poll::Ready(Err(Status::with_error_details(
                Code::ResourceExhausted,
                "limited",
                ErrorDetails::with_retry_info(Some(Duration::from_secs(5))),
            )
            .into()))
        }

        fn call(&mut self, _: Request<Body>) -> Self::Future {
            panic!("dispatched without readiness")
        }
    }

    #[tokio::test(start_paused = true)]
    async fn readiness_is_cancellable_and_preserves_status_details_for_concurrent_calls() {
        let sdk = build_with_channel_factory(builder(), |_| {
            Ok(Gate {
                first: Arc::new(AtomicBool::new(true)),
                waiting: false,
            })
        })
        .unwrap();
        let client = sdk
            .unary_client_builder()
            .table("t.s.rows")
            .headers_provider(Arc::new(Headers::default()))
            .json()
            .recovery(false)
            .build()
            .await
            .unwrap();
        let first = client.ingest_record("{}".to_owned());
        tokio::pin!(first);
        assert!(futures::poll!(&mut first).is_pending());

        let error = client.ingest_record("{}".to_owned()).await.unwrap_err();
        let ZerobusError::UnaryIngestError(status) = error else {
            panic!("{error:?}")
        };
        assert_eq!(status.code(), GrpcCode::ResourceExhausted);
        assert_eq!(status.retry_delay(), Some(Duration::from_secs(5)));
        assert!(
            matches!(first.await, Err(ZerobusError::UnaryIngestError(status)) if status.code() == GrpcCode::DeadlineExceeded)
        );
    }
}
