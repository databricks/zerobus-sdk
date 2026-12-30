//! The gRPC transport every SDK request goes through.
//!
//! By default the SDK opens `tonic` channels from the builder's TLS and proxy
//! settings. A caller that owns a gRPC client stack passes it with
//! [`ZerobusSdkBuilder::grpc_channel`](crate::ZerobusSdkBuilder::grpc_channel).
//! Either way, the rest of the SDK only sees the type-erased [`ZerobusChannel`].

use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll};

use bytes::Bytes;
use http::header::USER_AGENT;
use http::HeaderValue;
use http_body::{Frame, SizeHint};
use tonic::body::Body;
use tower::util::BoxCloneSyncService;
use tower::{Service, ServiceExt};

use crate::proxy::ConnectorFactory;
use crate::{TlsConfig, ZerobusError, ZerobusResult};

/// Error type at the boundary with a caller-supplied channel.
pub(crate) type BoxError = Box<dyn std::error::Error + Send + Sync + 'static>;

type ResponseFuture =
    Pin<Box<dyn Future<Output = Result<http::Response<Body>, BoxError>> + Send + 'static>>;

/// The body of a gRPC request the SDK sends through a channel passed to
/// [`ZerobusSdkBuilder::grpc_channel`](crate::ZerobusSdkBuilder::grpc_channel).
///
/// It carries length-prefixed gRPC messages and, for ingestion streams, stays
/// open for the life of the stream. Services can take this body directly or
/// accept a body type that implements `From<GrpcRequestBody>`.
pub struct GrpcRequestBody(Body);

// Tonic-based stacks can take the original streaming body without reboxing it.
impl From<GrpcRequestBody> for Body {
    fn from(body: GrpcRequestBody) -> Self {
        body.0
    }
}

impl http_body::Body for GrpcRequestBody {
    type Data = Bytes;
    type Error = Box<dyn std::error::Error + Send + Sync>;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
        Pin::new(&mut self.0)
            .poll_frame(cx)
            .map_err(|status| Box::new(status) as Self::Error)
    }

    fn is_end_stream(&self) -> bool {
        self.0.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.0.size_hint()
    }
}

impl fmt::Debug for GrpcRequestBody {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GrpcRequestBody").finish_non_exhaustive()
    }
}

/// A type-erased, cloneable gRPC channel. Clones share the wrapped service's
/// connections.
#[derive(Clone)]
pub(crate) struct ZerobusChannel {
    inner: BoxCloneSyncService<http::Request<Body>, http::Response<Body>, BoxError>,
    user_agent: Option<HeaderValue>,
}

impl ZerobusChannel {
    pub(crate) fn new(channel: tonic::transport::Channel) -> Self {
        Self {
            inner: BoxCloneSyncService::new(channel.map_err(Into::into)),
            user_agent: None, // Already set on the tonic endpoint.
        }
    }

    pub(crate) fn custom<S, R, B>(service: S) -> Self
    where
        S: Service<http::Request<R>, Response = http::Response<B>> + Clone + Send + 'static,
        R: From<GrpcRequestBody> + 'static,
        S::Error: Into<BoxError>,
        S::Future: Send + 'static,
        B: http_body::Body<Data = Bytes> + Send + 'static,
        B::Error: Into<BoxError>,
    {
        let service = service
            .map_request(|request: http::Request<Body>| {
                request.map(|body| R::from(GrpcRequestBody(body)))
            })
            .map_response(|response: http::Response<B>| response.map(Body::new))
            .map_err(Into::into);
        Self {
            inner: BoxCloneSyncService::new(SyncService(Mutex::new(service))),
            user_agent: None,
        }
    }

    /// Appends `user_agent` to the `user-agent` of every request, as tonic's
    /// `Endpoint::user_agent` does for the SDK's own channels.
    #[allow(clippy::result_large_err)]
    pub(crate) fn with_user_agent(mut self, user_agent: &str) -> ZerobusResult<Self> {
        let user_agent = HeaderValue::from_str(user_agent).map_err(|_| {
            ZerobusError::InvalidArgument(
                "the SDK identifier is not a valid user-agent value".to_string(),
            )
        })?;
        self.user_agent = Some(user_agent);
        Ok(self)
    }
}

impl fmt::Debug for ZerobusChannel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ZerobusChannel").finish_non_exhaustive()
    }
}

impl Service<http::Request<Body>> for ZerobusChannel {
    type Response = http::Response<Body>;
    type Error = BoxError;
    type Future = ResponseFuture;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, mut request: http::Request<Body>) -> Self::Future {
        if let Some(user_agent) = &self.user_agent {
            let headers = request.headers_mut();
            let value = match headers.get(USER_AGENT) {
                Some(existing) => {
                    let mut combined = existing.as_bytes().to_vec();
                    combined.push(b' ');
                    combined.extend_from_slice(user_agent.as_bytes());
                    // Joining two valid values with a space is always valid.
                    HeaderValue::from_bytes(&combined).unwrap_or_else(|_| user_agent.clone())
                }
                None => user_agent.clone(),
            };
            headers.insert(USER_AGENT, value);
        }
        self.inner.call(request)
    }
}

/// Where the SDK's gRPC channels come from.
#[derive(Clone)]
pub(crate) enum ChannelBackend {
    /// Channels the SDK opens with tonic, from the builder's TLS and proxy settings.
    Tonic {
        tls_config: Arc<dyn TlsConfig>,
        connector_factory: Option<ConnectorFactory>,
    },
    /// Clones of the channel passed to `ZerobusSdkBuilder::grpc_channel`.
    Custom(ZerobusChannel),
}

/// Makes a `Send` service `Sync`, so callers' services need not be. Requests
/// never lock: `poll_ready` and `call` take `&mut self` and use
/// `Mutex::get_mut`. Only `clone` takes the lock, briefly.
struct SyncService<S>(Mutex<S>);

impl<S: Clone> Clone for SyncService<S> {
    fn clone(&self) -> Self {
        let inner = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        Self(Mutex::new(inner.clone()))
    }
}

impl<S, Request> Service<Request> for SyncService<S>
where
    S: Service<Request>,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = S::Future;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.0
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner)
            .poll_ready(cx)
    }

    fn call(&mut self, request: Request) -> Self::Future {
        self.0
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner)
            .call(request)
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use http_body_util::BodyExt;

    use super::*;

    /// Records the `user-agent` and body of each request; answers with an empty body.
    #[derive(Clone, Default)]
    struct RecordingService {
        seen: Arc<Mutex<Vec<Option<String>>>>,
    }

    impl Service<http::Request<GrpcRequestBody>> for RecordingService {
        type Response = http::Response<Body>;
        type Error = BoxError;
        type Future = Pin<Box<dyn Future<Output = Result<Self::Response, BoxError>> + Send>>;

        fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, request: http::Request<GrpcRequestBody>) -> Self::Future {
            let user_agent = request
                .headers()
                .get(USER_AGENT)
                .map(|v| v.to_str().unwrap().to_string());
            self.seen.lock().unwrap().push(user_agent);
            Box::pin(async move {
                // Bodies reach the service intact.
                let body = request.into_body().collect().await?.to_bytes();
                assert_eq!(body, Bytes::from_static(b"payload"));
                Ok(http::Response::new(Body::empty()))
            })
        }
    }

    /// `Cell` makes this service `Send` but not `Sync`.
    #[derive(Clone, Default)]
    struct NotSyncService {
        calls: Cell<u32>,
        inner: RecordingService,
    }

    impl Service<http::Request<GrpcRequestBody>> for NotSyncService {
        type Response = http::Response<Body>;
        type Error = BoxError;
        type Future = <RecordingService as Service<http::Request<GrpcRequestBody>>>::Future;

        fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            self.inner.poll_ready(cx)
        }

        fn call(&mut self, request: http::Request<GrpcRequestBody>) -> Self::Future {
            self.calls.set(self.calls.get() + 1);
            self.inner.call(request)
        }
    }

    fn request() -> http::Request<Body> {
        http::Request::new(Body::new(http_body_util::Full::new(Bytes::from_static(
            b"payload",
        ))))
    }

    async fn send(channel: &ZerobusChannel, request: http::Request<Body>) {
        channel
            .clone()
            .ready()
            .await
            .unwrap()
            .call(request)
            .await
            .unwrap();
    }

    fn assert_send_sync<T: Send + Sync>() {}

    #[test]
    fn channel_types_are_send_and_sync() {
        assert_send_sync::<ZerobusChannel>();
        assert_send_sync::<ChannelBackend>();
    }

    #[tokio::test]
    async fn custom_channel_gets_sdk_user_agent() {
        let service = RecordingService::default();
        let channel = ZerobusChannel::custom(service.clone())
            .with_user_agent("zerobus-sdk-rs/test my-app/1.0")
            .unwrap();

        send(&channel, request()).await;
        let mut with_existing = request();
        with_existing
            .headers_mut()
            .insert(USER_AGENT, HeaderValue::from_static("caller/2.0"));
        send(&channel, with_existing).await;

        assert_eq!(
            *service.seen.lock().unwrap(),
            vec![
                Some("zerobus-sdk-rs/test my-app/1.0".to_string()),
                Some("caller/2.0 zerobus-sdk-rs/test my-app/1.0".to_string()),
            ]
        );
    }

    #[test]
    fn custom_channel_rejects_invalid_user_agent() {
        assert!(matches!(
            ZerobusChannel::custom(RecordingService::default()).with_user_agent("bad\nagent"),
            Err(ZerobusError::InvalidArgument(_))
        ));
    }

    #[tokio::test]
    async fn accepts_services_that_are_not_sync() {
        let service = NotSyncService::default();
        let seen = Arc::clone(&service.inner.seen);
        let channel = ZerobusChannel::custom(service);

        send(&channel, request()).await;
        send(&channel, request()).await;
        assert_eq!(seen.lock().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn request_body_errors_keep_their_grpc_status() {
        let failing = http_body_util::StreamBody::new(futures::stream::iter([Err::<
            Frame<Bytes>,
            tonic::Status,
        >(
            tonic::Status::resource_exhausted("too big"),
        )]));
        let body = GrpcRequestBody(Body::new(failing));
        // A tonic-based channel wraps the body back into tonic's own type.
        let error = Body::new(body).collect().await.unwrap_err();
        assert_eq!(error.code(), tonic::Code::ResourceExhausted);
    }
}
