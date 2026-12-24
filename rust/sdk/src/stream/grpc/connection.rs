//! gRPC stream connection setup.
//!
//! This module is transport-specific: it opens the bidirectional gRPC stream
//! used by `ZerobusStream`. It handles both stream kinds through the transport
//! seam (`super::transport`): ephemeral streams over the `EphemeralStream` RPC
//! and persistent streams over `PersistentStream`.
//! The Arrow Flight transport has its own equivalent under `stream/arrow/`.

use std::sync::Arc;

use prost::Message;
use tokio::time::Duration;
use tracing::{debug, error, info, instrument, warn};

use super::supervisor::StreamInitInfo;
use super::transport::{
    self, GrpcConnectionMode, InboundStream, Opened, OutboundSink, StreamOpenParams,
};
use crate::grpc_channel::{AttemptProgress, ChannelTimeout, GrpcChannelSource, GrpcClient};
use crate::grpc_status::GrpcStatus;
use crate::headers_provider::grpc_metadata_from_headers;
use crate::{HeadersProvider, TableProperties, ZerobusError, ZerobusResult};
use crate::{OffsetId, RecordType};

/// A freshly opened stream connection: the outbound sink, the inbound response
/// stream, the server-assigned `stream_id`, and (persistent resume or seeded
/// create only) the watermark to continue from.
pub(super) struct StreamConnection {
    pub(super) sink: OutboundSink,
    pub(super) inbound: InboundStream,
    pub(super) init_info: StreamInitInfo,
}

impl super::ZerobusStream {
    /// Gets the channel for one stream attempt within `timeout_ms`, so a
    /// certificate read that stalls fails the attempt instead of hanging it.
    pub(super) async fn attempt_channel(
        source: &GrpcChannelSource,
        timeout_ms: u64,
    ) -> ZerobusResult<(GrpcClient, ChannelTimeout)> {
        tokio::time::timeout(Duration::from_millis(timeout_ms), source.client())
            .await
            .map_err(|_| {
                ZerobusError::CreateStreamError(GrpcStatus::deadline_exceeded(
                    "Stream creation timed out getting a gRPC channel: reading the TLS files did not finish",
                ))
            })?
    }

    /// Opens a stream connection to the Zerobus API for the given transport
    /// kind. Returns the sink, inbound stream, stream id, and resume watermark.
    ///
    /// On a server-side authentication rejection it asks the headers provider
    /// to invalidate cached credentials so the next attempt re-derives them.
    /// This covers IdP-revoked tokens, not a same-named table recreated within
    /// the token's lifetime, which the server accepts.
    pub(super) async fn create_stream_connection(
        channel: GrpcClient,
        table_properties: &TableProperties,
        headers_provider: &Arc<dyn HeadersProvider>,
        record_type: RecordType,
        kind: &GrpcConnectionMode,
        progress: &Arc<AttemptProgress>,
    ) -> ZerobusResult<StreamConnection> {
        let result = Self::create_stream_connection_inner(
            channel,
            table_properties,
            headers_provider,
            record_type,
            kind,
            progress,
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
        channel: GrpcClient,
        table_properties: &TableProperties,
        headers_provider: &Arc<dyn HeadersProvider>,
        record_type: RecordType,
        kind: &GrpcConnectionMode,
        recovery_timeout_ms: u64,
        channel_timeout: &ChannelTimeout,
    ) -> ZerobusResult<StreamConnection> {
        let attempt_timeout = Duration::from_millis(recovery_timeout_ms);
        let attempt_started = tokio::time::Instant::now();
        let progress = Arc::new(AttemptProgress::default());
        let result = channel_timeout
            .bounded(
                recovery_timeout_ms,
                &progress,
                Self::create_stream_connection_inner(
                    channel,
                    table_properties,
                    headers_provider,
                    record_type,
                    kind,
                    &progress,
                ),
            )
            .await;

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
        mut channel: GrpcClient,
        table_properties: &TableProperties,
        headers_provider: &Arc<dyn HeadersProvider>,
        record_type: RecordType,
        kind: &GrpcConnectionMode,
        progress: &Arc<AttemptProgress>,
    ) -> ZerobusResult<StreamConnection> {
        let outbound = transport::make_outbound(kind);
        let headers = headers_provider.get_headers().await?;
        let stream_metadata = grpc_metadata_from_headers(headers, &table_properties.table_name)?;

        let (sink, mut inbound) =
            transport::open_rpc(outbound, &mut channel, stream_metadata, progress).await?;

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
    use super::*;
    use crate::grpc_channel::test_support::{
        file_settings, is_deadline, rotated_source, stalled_endpoint, watchdog, ReadyHeaders,
        StalledHeaders, SwitchableTlsConfig,
    };
    use crate::ZerobusStream;

    /// Runs the initial stream setup on the source's current channel.
    async fn initial_setup(
        source: &GrpcChannelSource,
        headers_provider: Arc<dyn HeadersProvider>,
    ) -> ZerobusResult<StreamConnection> {
        let (channel, channel_timeout) = source.client().await.unwrap();
        let table_properties = TableProperties {
            table_name: "catalog.schema.table".into(),
            descriptor_proto: None,
            message_descriptor: None,
            #[cfg(feature = "avro")]
            avro_schema: None,
        };
        ZerobusStream::create_initial_stream_connection(
            channel,
            &table_properties,
            &headers_provider,
            RecordType::Json,
            &GrpcConnectionMode::Ephemeral,
            200,
            &channel_timeout,
        )
        .await
    }

    /// The rotated channel's TLS handshake never completes, so the request was
    /// sent and went unanswered: the stream setup falls back to the previous channel.
    /// Paused time moves only once the request waits in the handshake.
    #[tokio::test(start_paused = true)]
    async fn a_stalled_stream_setup_on_a_rotated_channel_falls_back() {
        let (listener, endpoint) = stalled_endpoint();
        let (source, _, previous, rotated) = rotated_source(&endpoint).await;

        let Err(err) = initial_setup(&source, Arc::new(ReadyHeaders)).await else {
            panic!("a stalled handshake must fail the stream setup");
        };
        assert!(is_deadline(&err), "{err:?}");

        assert_eq!(source.next_channel_fingerprint_for_test().await, previous);
        assert_ne!(previous, rotated);
        drop(listener);
    }

    /// A headers provider that stalls never sends a request, so the timeout says
    /// nothing about the rotated channel and it stays selected.
    #[tokio::test]
    async fn a_stalled_headers_provider_keeps_the_rotated_channel_selected() {
        let (source, _, _, rotated) = rotated_source("https://localhost:443").await;

        assert!(initial_setup(&source, Arc::new(StalledHeaders))
            .await
            .is_err());

        assert_eq!(source.next_channel_fingerprint_for_test().await, rotated);
    }

    /// The first open has no channel to use while the certificate files are read,
    /// so a read that stalls fails the attempt at its deadline.
    #[tokio::test]
    async fn a_stalled_file_read_fails_the_stream_attempt_at_its_deadline() {
        let (_dir, settings) = file_settings();
        let source = GrpcChannelSource::new(
            "https://localhost:443".to_string(),
            Arc::from(crate::DEFAULT_SDK_IDENTIFIER),
            SwitchableTlsConfig::new(settings),
            None,
        );
        let (_entered, release) = source.stall_next_file_read_for_test();

        let Err(err) = watchdog(ZerobusStream::attempt_channel(&source, 50)).await else {
            panic!("a stalled file read must fail the attempt");
        };

        assert!(is_deadline(&err), "{err:?}");
        assert!(err.to_string().contains("reading the TLS files"), "{err}");
        drop(release);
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
