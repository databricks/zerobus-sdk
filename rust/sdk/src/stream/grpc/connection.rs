//! gRPC stream connection setup.
//!
//! This module is transport-specific: it opens the bidirectional gRPC stream
//! used by `ZerobusStream`. It handles both stream kinds through the transport
//! seam (`super::transport`): ephemeral streams over the `EphemeralStream` RPC
//! and persistent streams over `PersistentStream`.
//! The Arrow Flight transport has its own equivalent under `stream/arrow/`.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use prost::Message;
use tokio::time::Duration;
use tonic::metadata::MetadataMap;
use tonic::transport::Channel;
use tracing::{debug, error, info, instrument, warn};

use super::supervisor::StreamInitInfo;
use super::transport::{
    self, GrpcConnectionMode, InboundStream, Opened, OutboundSink, StreamOpenParams,
};
use crate::databricks::zerobus::zerobus_client::ZerobusClient;
use crate::grpc_status::GrpcStatus;
use crate::headers_provider::grpc_metadata_from_headers;
use crate::{HeadersProvider, TableProperties, ZerobusError, ZerobusResult};
use crate::{OffsetId, RecordType};

/// One stream-open attempt: when its deadline falls, and whether it was waiting
/// on the server when it ended.
pub(super) struct OpenAttempt {
    /// `None` when the timeout is too far out to represent.
    deadline: Option<tokio::time::Instant>,
    waiting_on_server: AtomicBool,
}

impl OpenAttempt {
    pub(super) fn new(timeout: Duration) -> Self {
        Self {
            deadline: tokio::time::Instant::now().checked_add(timeout),
            waiting_on_server: AtomicBool::new(false),
        }
    }

    /// Whether the attempt's deadline cut it off while it waited on the server.
    pub(super) fn ended_waiting_on_server(&self) -> bool {
        self.waiting_on_server.load(Ordering::Relaxed)
    }

    fn deadline_passed(&self) -> bool {
        self.deadline
            .is_some_and(|deadline| tokio::time::Instant::now() >= deadline)
    }
}

/// A freshly opened stream connection: the outbound sink, the inbound response
/// stream, the server-assigned `stream_id`, and (persistent resume or seeded
/// create only) the watermark to continue from.
pub(super) struct StreamConnection {
    pub(super) sink: OutboundSink,
    pub(super) inbound: InboundStream,
    pub(super) init_info: StreamInitInfo,
}

impl super::ZerobusStream {
    /// Opens a stream connection to the Zerobus API for the given transport
    /// kind. Returns the sink, inbound stream, stream id, and resume watermark.
    ///
    /// On a server-side authentication rejection it asks the headers provider
    /// to invalidate cached credentials so the next attempt re-derives them.
    /// This covers IdP-revoked tokens, not a same-named table recreated within
    /// the token's lifetime, which the server accepts.
    ///
    /// Records in `attempt` whether its deadline ended it while it waited on the
    /// server, from just before the RPC starts until the server's reply comes
    /// back, rather than on the headers provider, credential invalidation or a
    /// server error.
    pub(super) async fn create_stream_connection(
        channel: ZerobusClient<Channel>,
        table_properties: &TableProperties,
        headers_provider: &Arc<dyn HeadersProvider>,
        record_type: RecordType,
        kind: &GrpcConnectionMode,
        attempt: &OpenAttempt,
    ) -> ZerobusResult<StreamConnection> {
        let result = Self::create_stream_connection_inner(
            channel,
            table_properties,
            headers_provider,
            record_type,
            kind,
            attempt,
        )
        .await;
        if let Err(err) = &result {
            if err.is_auth_rejection() {
                headers_provider.invalidate().await;
            }
        }
        result
    }

    /// Initial-setup variant of [`create_stream_connection`] that bounds both the
    /// connection and the post-rejection credential invalidation under a single
    /// `recovery_timeout_ms` deadline.
    ///
    /// This preserves the original auth rejection if a custom provider stalls in
    /// `invalidate()`, so a stalled provider cannot turn a known auth rejection into a
    /// retryable `DeadlineExceeded` and thereby bypass the one-shot auth-retry limit.
    /// Reconnect keeps using [`create_stream_connection`] so its behavior is unchanged.
    pub(super) async fn create_initial_stream_connection(
        channel: ZerobusClient<Channel>,
        table_properties: &TableProperties,
        headers_provider: &Arc<dyn HeadersProvider>,
        record_type: RecordType,
        kind: &GrpcConnectionMode,
        attempt: &OpenAttempt,
        recovery_timeout_ms: u64,
    ) -> ZerobusResult<StreamConnection> {
        let attempt_timeout = Duration::from_millis(recovery_timeout_ms);
        let attempt_started = tokio::time::Instant::now();
        let result = tokio::time::timeout(
            attempt_timeout,
            Self::create_stream_connection_inner(
                channel,
                table_properties,
                headers_provider,
                record_type,
                kind,
                attempt,
            ),
        )
        .await
        .map_err(|_| {
            ZerobusError::CreateStreamError(GrpcStatus::deadline_exceeded(
                "Stream creation timed out",
            ))
        })?;

        if let Err(err) = &result {
            let invalidate_timeout = attempt_timeout.saturating_sub(attempt_started.elapsed());
            if err.is_auth_rejection()
                && tokio::time::timeout(invalidate_timeout, headers_provider.invalidate())
                    .await
                    .is_err()
            {
                warn!(
                    timeout_ms = recovery_timeout_ms,
                    "Initial headers provider invalidation timed out; preserving auth rejection"
                );
            }
        }
        result
    }

    #[instrument(level = "debug", skip_all, fields(table_name = %table_properties.table_name))]
    async fn create_stream_connection_inner(
        channel: ZerobusClient<Channel>,
        table_properties: &TableProperties,
        headers_provider: &Arc<dyn HeadersProvider>,
        record_type: RecordType,
        kind: &GrpcConnectionMode,
        attempt: &OpenAttempt,
    ) -> ZerobusResult<StreamConnection> {
        let headers = headers_provider.get_headers().await?;
        let stream_metadata = grpc_metadata_from_headers(headers, &table_properties.table_name)?;
        // A headers provider that blocks the thread can return after the deadline
        // without the timer seeing it; the attempt is over and never reached the server.
        if attempt.deadline_passed() {
            return Err(ZerobusError::CreateStreamError(
                GrpcStatus::deadline_exceeded("Stream creation timed out"),
            ));
        }

        attempt.waiting_on_server.store(true, Ordering::Relaxed);
        let result = Self::open_on_channel(
            channel,
            stream_metadata,
            table_properties,
            record_type,
            kind,
        )
        .await;
        attempt.waiting_on_server.store(false, Ordering::Relaxed);
        result
    }

    async fn open_on_channel(
        mut channel: ZerobusClient<Channel>,
        stream_metadata: MetadataMap,
        table_properties: &TableProperties,
        record_type: RecordType,
        kind: &GrpcConnectionMode,
    ) -> ZerobusResult<StreamConnection> {
        let outbound = transport::make_outbound(kind);
        let (sink, mut inbound) =
            transport::open_rpc(outbound, &mut channel, stream_metadata).await?;

        let open_params = Self::build_open_params(table_properties, record_type)?;

        debug!("Sending stream-open request.");
        sink.send_open(open_params).await.map_err(|_| {
            error!(table_name = %table_properties.table_name, "Failed to send stream-open request");
            ZerobusError::StreamClosedError(GrpcStatus::internal(
                "Failed to send stream-open request",
            ))
        })?;

        debug!("Waiting for stream-open response.");
        let opened = inbound.recv_open().await?;

        let init_info = Self::validate_open_response(kind, opened)?;
        info!(stream_id = %init_info.stream_id, last_committed_offset = ?init_info.last_committed_offset, "Successfully opened stream");

        Ok(StreamConnection {
            sink,
            inbound,
            init_info,
        })
    }

    fn validate_open_response(
        kind: &GrpcConnectionMode,
        opened: Opened,
    ) -> ZerobusResult<StreamInitInfo> {
        match kind {
            GrpcConnectionMode::Ephemeral => match opened {
                Opened::Created { stream_id } => Ok(StreamInitInfo {
                    stream_id,
                    last_committed_offset: None,
                }),
                _ => Err(Self::mismatched_open_response()),
            },
            GrpcConnectionMode::Persistent {
                resume_stream_id,
                offset_id_seed,
            } => Self::validate_persistent_open_response(
                resume_stream_id.as_deref(),
                *offset_id_seed,
                opened,
            ),
        }
    }

    fn validate_persistent_open_response(
        resume_stream_id: Option<&str>,
        offset_id_seed: Option<OffsetId>,
        opened: Opened,
    ) -> ZerobusResult<StreamInitInfo> {
        match (resume_stream_id, opened) {
            // A stream created at seed `s` starts as if `s - 1` were committed,
            // which is also what a resume before its first commit returns.
            (None, Opened::Created { stream_id }) => Ok(StreamInitInfo {
                stream_id,
                last_committed_offset: offset_id_seed.filter(|seed| *seed > 0).map(|seed| seed - 1),
            }),
            (
                Some(stream_id),
                Opened::Resumed {
                    last_committed_offset,
                },
            ) => Ok(StreamInitInfo {
                stream_id: stream_id.to_string(),
                last_committed_offset,
            }),
            _ => Err(Self::mismatched_open_response()),
        }
    }

    fn mismatched_open_response() -> ZerobusError {
        ZerobusError::UnexpectedStreamResponseError(
            "Persistent stream setup response did not match the requested operation".to_string(),
        )
    }

    /// Resolves the schema inputs used to construct either a create or resume
    /// opening message. Encodes and validates the descriptor for proto streams.
    fn build_open_params(
        table_properties: &TableProperties,
        record_type: RecordType,
    ) -> ZerobusResult<StreamOpenParams> {
        let descriptor_proto = if record_type == RecordType::Proto {
            Some(
                table_properties
                    .descriptor_proto
                    .as_ref()
                    .ok_or_else(|| {
                        ZerobusError::InvalidArgument(
                            "Descriptor proto is required for Proto record type".to_string(),
                        )
                    })?
                    .encode_to_vec(),
            )
        } else {
            None
        };

        #[cfg(feature = "avro")]
        let avro_schema_json = table_properties
            .avro_schema
            .as_ref()
            .map(|schema| schema.json.clone());
        #[cfg(not(feature = "avro"))]
        let avro_schema_json = None;

        Ok(StreamOpenParams {
            table_name: table_properties.table_name.to_string(),
            descriptor_proto,
            record_type,
            avro_schema_json,
        })
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use async_trait::async_trait;
    use tonic::transport::Endpoint;

    use super::*;
    use crate::ZerobusStream;

    struct StaticHeaders;

    #[async_trait]
    impl HeadersProvider for StaticHeaders {
        async fn get_headers(&self) -> ZerobusResult<HashMap<&'static str, String>> {
            Ok(HashMap::from([(
                "authorization",
                "Bearer test".to_string(),
            )]))
        }
    }

    // A headers provider that blocks the thread can come back after the deadline
    // without the timer firing; a zero timeout stands in for that.
    #[tokio::test]
    async fn an_attempt_whose_deadline_passed_during_the_headers_never_waits_on_the_server() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let refused = format!("http://{}", listener.local_addr().unwrap());
        drop(listener);
        let channel = ZerobusClient::new(Endpoint::from_shared(refused).unwrap().connect_lazy());
        let table_properties = TableProperties {
            table_name: "catalog.schema.table".into(),
            descriptor_proto: None,
            message_descriptor: None,
            #[cfg(feature = "avro")]
            avro_schema: None,
        };
        let headers_provider: Arc<dyn HeadersProvider> = Arc::new(StaticHeaders);
        let attempt = OpenAttempt::new(Duration::ZERO);

        let result = ZerobusStream::create_stream_connection(
            channel,
            &table_properties,
            &headers_provider,
            RecordType::Json,
            &GrpcConnectionMode::Ephemeral,
            &attempt,
        )
        .await;

        match result {
            Err(ZerobusError::CreateStreamError(status)) => {
                assert_eq!(status.code(), crate::GrpcCode::DeadlineExceeded);
                assert_eq!(status.message(), "Stream creation timed out");
            }
            Err(err) => panic!("the attempt must stop before the RPC, got: {err}"),
            Ok(_) => panic!("the attempt must stop before the RPC"),
        }
        assert!(!attempt.ended_waiting_on_server());
    }

    #[test]
    fn persistent_create_accepts_create_response() {
        let kind = GrpcConnectionMode::Persistent {
            resume_stream_id: None,
            offset_id_seed: None,
        };
        let opened = Opened::Created {
            stream_id: "created-id".to_string(),
        };
        let init = ZerobusStream::validate_open_response(&kind, opened).unwrap();
        assert_eq!(init.stream_id, "created-id");
        assert_eq!(init.last_committed_offset, None);
    }

    #[test]
    fn persistent_create_with_seed_starts_after_seed_minus_one() {
        for (seed, expected) in [(Some(0), None), (Some(1), Some(0)), (Some(42), Some(41))] {
            let kind = GrpcConnectionMode::Persistent {
                resume_stream_id: None,
                offset_id_seed: seed,
            };
            let opened = Opened::Created {
                stream_id: "created-id".to_string(),
            };
            let init = ZerobusStream::validate_open_response(&kind, opened).unwrap();
            assert_eq!(init.last_committed_offset, expected, "seed {seed:?}");
        }
    }

    #[test]
    fn persistent_resume_accepts_resume_response() {
        let kind = GrpcConnectionMode::Persistent {
            resume_stream_id: Some("stream-id".to_string()),
            offset_id_seed: None,
        };
        let opened = Opened::Resumed {
            last_committed_offset: Some(3),
        };
        let init = ZerobusStream::validate_open_response(&kind, opened).unwrap();
        assert_eq!(init.stream_id, "stream-id");
        assert_eq!(init.last_committed_offset, Some(3));
    }

    #[test]
    fn persistent_create_rejects_resume_response() {
        let kind = GrpcConnectionMode::Persistent {
            resume_stream_id: None,
            offset_id_seed: None,
        };
        let opened = Opened::Resumed {
            last_committed_offset: Some(3),
        };
        assert!(ZerobusStream::validate_open_response(&kind, opened).is_err());
    }

    #[test]
    fn persistent_resume_rejects_create_response() {
        let kind = GrpcConnectionMode::Persistent {
            resume_stream_id: Some("stream-id".to_string()),
            offset_id_seed: None,
        };
        let opened = Opened::Created {
            stream_id: "other-id".to_string(),
        };
        assert!(ZerobusStream::validate_open_response(&kind, opened).is_err());
    }
}
