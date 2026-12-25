//! Unary ingestion client: one `InsertRecords` call per batch, no stream.
//!
//! [`UnaryClient::ingest_records`] converts the records, checks that each one is
//! exactly one valid JSON object, joins them into one JSON array (the
//! request's `records_json` body), and sends it, retrying retryable errors.
//! Each attempt is bounded by `server_lack_of_ack_timeout_ms`.
//! The server answers only once the batch is durable, so a successful call has
//! nothing left to flush or acknowledge.

use std::fmt;
use std::sync::Arc;
#[cfg(feature = "test-hooks")]
use std::sync::Mutex;
use std::time::Duration;

#[cfg(feature = "test-hooks")]
use tokio::sync::{oneshot, Notify};
use tracing::{instrument, trace, warn};

use crate::backoff::retry_with_delays;
use crate::builder::HeadersProviderFactory;
use crate::databricks::zerobus::InsertRecordsRequest;
use crate::errors::should_retry_initial_connection;
use crate::grpc_channel::GrpcChannelSource;
use crate::grpc_status::GrpcStatus;
use crate::headers_provider::grpc_metadata_from_headers;
use crate::{EncodedRecord, HeadersProvider, PreparedInput, ZerobusError, ZerobusResult};

/// The builder settings a unary client reads.
pub(crate) struct UnaryOptions {
    pub(crate) recovery: bool,
    pub(crate) recovery_retries: u32,
    pub(crate) recovery_backoff_ms: u64,
    pub(crate) server_lack_of_ack_timeout_ms: u64,
    pub(crate) max_ingest_payload_bytes: usize,
}

/// The result of a successful unary ingest call.
///
/// It has no fields: the server returns no data for `InsertRecords`. It is
/// `#[non_exhaustive]`, so fields can be added if the server starts returning
/// data, without a breaking change.
#[derive(Debug, Default)]
#[non_exhaustive]
pub struct UnaryIngestResult {}

#[cfg(feature = "test-hooks")]
type RetryBackoffNotifications = (Arc<Notify>, Arc<Notify>, oneshot::Sender<ZerobusError>);

/// A client that ingests JSON records into one table without opening a stream.
///
/// Each [`ingest_records`](Self::ingest_records) call sends its batch in one
/// unary `InsertRecords` request and returns once the server confirms the
/// batch is durable. Nothing is buffered client-side: there are no offsets, no
/// flush, and no close. Use it for sparse traffic, such as a few batches per
/// minute, when keeping a stream open is not worth it.
///
/// Each call waits for the server, so sending one record per call is slow. For
/// continuous ingestion, use a [`ZerobusStream`](crate::ZerobusStream) with
/// the ingest-then-`flush()` pattern, which keeps many records in flight
/// instead of waiting on each batch.
///
/// Build one with
/// [`ZerobusSdk::unary_client_builder`](crate::ZerobusSdk::unary_client_builder).
/// All unary clients of one SDK share one connection. The client is
/// `Send + Sync`: share it across tasks with an `Arc`, and concurrent calls run
/// in parallel. It runs no background tasks and has no `close()`; dropping it
/// is enough.
///
/// # Examples
///
/// ```no_run
/// # use databricks_zerobus_ingest_sdk::*;
/// # async fn example(client: UnaryClient) -> Result<(), ZerobusError> {
/// // One call per batch; it returns once both records are durable.
/// client
///     .ingest_records([
///         JsonString(r#"{"id":1,"status":"pending"}"#.to_string()),
///         JsonString(r#"{"id":2,"status":"shipped"}"#.to_string()),
///     ])
///     .await?;
/// # Ok(())
/// # }
/// ```
pub struct UnaryClient {
    channel_source: Arc<GrpcChannelSource>,
    table_name: String,
    /// Gives each call its own provider, so a call's auth rejection invalidates
    /// only the token that call was served.
    headers_provider_factory: HeadersProviderFactory,
    options: UnaryOptions,
    #[cfg(feature = "test-hooks")]
    retry_backoff_notifications: Mutex<Option<RetryBackoffNotifications>>,
}

impl fmt::Debug for UnaryClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("UnaryClient")
            .field("table_name", &self.table_name)
            .finish_non_exhaustive()
    }
}

impl UnaryClient {
    pub(crate) fn new(
        channel_source: Arc<GrpcChannelSource>,
        table_name: String,
        headers_provider_factory: HeadersProviderFactory,
        options: UnaryOptions,
    ) -> Self {
        Self {
            channel_source,
            table_name,
            headers_provider_factory,
            options,
            #[cfg(feature = "test-hooks")]
            retry_backoff_notifications: Mutex::new(None),
        }
    }

    /// Test-only: observes the next retry's error and its backoff starting and ending.
    #[cfg(feature = "test-hooks")]
    #[doc(hidden)]
    pub fn arm_retry_backoff_notifications(
        &self,
    ) -> (Arc<Notify>, Arc<Notify>, oneshot::Receiver<ZerobusError>) {
        let started = Arc::new(Notify::new());
        let ended = Arc::new(Notify::new());
        let (error_tx, error_rx) = oneshot::channel();
        *self.retry_backoff_notifications.lock().unwrap() =
            Some((Arc::clone(&started), Arc::clone(&ended), error_tx));
        (started, ended, error_rx)
    }

    /// Sends a single record; the same as [`ingest_records`](Self::ingest_records)
    /// with one record.
    ///
    /// Each call waits until the record is durable. For anything but very sparse
    /// traffic, collect records and send them with `ingest_records` instead.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # use databricks_zerobus_ingest_sdk::*;
    /// # async fn example(client: UnaryClient) -> Result<(), ZerobusError> {
    /// // Very sparse traffic only: this call returns once the record is durable.
    /// client
    ///     .ingest_record(JsonString(r#"{"id":3,"status":"delivered"}"#.to_string()))
    ///     .await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn ingest_record(
        &self,
        record: impl Into<PreparedInput>,
    ) -> ZerobusResult<UnaryIngestResult> {
        self.ingest_records([record]).await
    }

    /// Sends all records in one `InsertRecords` call and returns once the server
    /// confirms they are durable.
    ///
    /// All-or-nothing: one invalid record rejects the whole batch. Retryable
    /// failures are retried per the builder's retry settings. A retried batch
    /// can be written more than once if an earlier attempt already reached the
    /// server (at-least-once, like ephemeral stream recovery). With
    /// `recovery(false)` nothing is retried, so the SDK never writes a batch
    /// twice. In both modes, an error returned after the request was sent leaves
    /// it unknown whether the batch was written; only the client-side
    /// `InvalidArgument` errors below guarantee nothing was written.
    ///
    /// An empty batch returns at once without sending anything, like stream
    /// ingest.
    ///
    /// # Arguments
    ///
    /// * `records` - The records to ingest, accepted as the same record types as
    ///   stream ingest (`JsonValue`, `JsonString`, or `String`).
    ///
    /// # Errors
    ///
    /// * `InvalidArgument` - A record that is not JSON (e.g. `ProtoMessage`), a
    ///   record that is not exactly one valid JSON object, or a batch whose
    ///   request body is larger than `max_ingest_payload_bytes`. The body check
    ///   counts the whole request body (brackets and commas included) and stops
    ///   at the first record that exceeds the limit; the message names the
    ///   0-based index of that record and the total size up to it, so don't
    ///   resend only the records from that index on. For a bad record, the
    ///   message names its 0-based index. It is also returned for settings
    ///   the SDK can't use: on the first call, a TLS file that is missing or
    ///   can't be read, TLS material passed as PEM data that the SDK can't use, or
    ///   a proxy URL that can't be parsed; on any call, a custom header from the
    ///   headers provider with an invalid name or value. Not retried, and nothing
    ///   is sent.
    /// * `UnaryIngestError` - The server rejected the batch, the server could not
    ///   be reached (`Unavailable`, for example a DNS, connection or TLS handshake
    ///   failure), or an attempt timed out (`DeadlineExceeded`), after retries are
    ///   exhausted. The attempt timeout also covers getting the headers, so a
    ///   headers provider that takes longer than `server_lack_of_ack_timeout_ms`
    ///   gives `DeadlineExceeded` although that attempt sent nothing.
    /// * `ChannelCreationError` - The SDK could not set up the channel: the
    ///   content of a TLS file can't be used (for example a certificate that
    ///   doesn't match the key while a rotation is in progress), or the proxy
    ///   connector can't load its root certificates. Retried.
    /// * `InvalidTableName` or `InvalidUCTokenError` - The headers provider returned
    ///   a table name or `authorization` value that isn't a valid HTTP header
    ///   value. Not retried.
    /// * Other errors from the headers provider, such as `TokenFetchError`.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # use databricks_zerobus_ingest_sdk::*;
    /// # use serde::Serialize;
    /// # async fn example(client: UnaryClient) -> Result<(), ZerobusError> {
    /// #[derive(Serialize)]
    /// struct Event {
    ///     id: i64,
    ///     status: String,
    /// }
    ///
    /// let batch: Vec<JsonValue<Event>> = (0..100)
    ///     .map(|id| JsonValue(Event { id, status: "pending".to_string() }))
    ///     .collect();
    /// // One call for the whole batch; it returns once all 100 records are durable.
    /// client.ingest_records(batch).await?;
    /// # Ok(())
    /// # }
    /// ```
    #[instrument(level = "trace", skip_all, fields(table_name = %self.table_name))]
    pub async fn ingest_records<I, T>(&self, records: I) -> ZerobusResult<UnaryIngestResult>
    where
        I: IntoIterator<Item = T>,
        T: Into<PreparedInput>,
    {
        let Some(records_json) =
            build_request_body(records, self.options.max_ingest_payload_bytes)?
        else {
            return Ok(UnaryIngestResult::default());
        };
        trace!(body_bytes = records_json.len(), "Sending InsertRecords");
        let request = InsertRecordsRequest {
            table_name: Some(self.table_name.clone()),
            records_json: Some(records_json.into()),
        };
        self.send_with_retries(&request).await?;
        Ok(UnaryIngestResult::default())
    }

    /// Sends the request, retrying retryable errors up to `recovery_retries` times.
    /// Each retry waits `recovery_backoff_ms` plus jitter, or at least the server's
    /// `RetryInfo` delay after a `ResourceExhausted` rejection (or the token
    /// endpoint's `Retry-After` after a 408 or 429), as stream retries do
    /// (see `crate::backoff`). One auth rejection may spend a retry so the
    /// invalidated credential is re-minted, unless the headers provider cannot
    /// refresh its credential.
    async fn send_with_retries(&self, request: &InsertRecordsRequest) -> ZerobusResult<()> {
        let options = &self.options;
        let headers_provider = (self.headers_provider_factory)();
        let headers_provider = headers_provider.as_ref();
        let mut auth_retry_available =
            options.recovery_retries > 0 && headers_provider.can_refresh();
        let max_attempts = if options.recovery {
            options.recovery_retries.saturating_add(1)
        } else {
            1
        };
        #[cfg(feature = "test-hooks")]
        let backoff_ended = Mutex::new(None::<Arc<Notify>>);
        let mut attempts = 0u32;
        let attempt = || {
            #[cfg(feature = "test-hooks")]
            if let Some(ended) = backoff_ended.lock().unwrap().take() {
                ended.notify_one();
            }
            attempts += 1;
            let attempt_no = attempts;
            async move {
                let result = self.send_attempt(request, headers_provider).await;
                if let Err(e) = &result {
                    warn!(
                        table_name = %self.table_name,
                        attempt = attempt_no,
                        max_attempts,
                        retryable = e.is_retryable(),
                        backoff_ms = options.recovery_backoff_ms,
                        "InsertRecords attempt failed: {}",
                        e
                    );
                }
                result
            }
        };
        let should_retry = |e: &ZerobusError| {
            let retry =
                should_retry_initial_connection(e, options.recovery, &mut auth_retry_available);
            #[cfg(feature = "test-hooks")]
            if retry {
                if let Some((started, ended, error_tx)) =
                    self.retry_backoff_notifications.lock().unwrap().take()
                {
                    let _ = error_tx.send(e.clone());
                    *backoff_ended.lock().unwrap() = Some(ended);
                    // No await separates this signal from arming the retry sleep,
                    // or the end signal above from its completion.
                    started.notify_one();
                }
            }
            retry
        };
        retry_with_delays(
            options.recovery_backoff_ms,
            options.recovery_retries,
            attempt,
            should_retry,
            Some(&self.table_name),
        )
        .await
    }

    /// One attempt, bounded by `server_lack_of_ack_timeout_ms`. After an auth
    /// rejection it invalidates the credential within the rest of that deadline,
    /// so a stalled provider cannot turn the rejection into a retryable timeout.
    async fn send_attempt(
        &self,
        request: &InsertRecordsRequest,
        headers_provider: &dyn HeadersProvider,
    ) -> ZerobusResult<()> {
        let timeout_ms = self.options.server_lack_of_ack_timeout_ms;
        let attempt_timeout = Duration::from_millis(timeout_ms);
        let attempt_started = tokio::time::Instant::now();
        let result = tokio::time::timeout(
            attempt_timeout,
            self.send_once(request.clone(), headers_provider),
        )
        .await
        .unwrap_or_else(|_| {
            Err(ZerobusError::UnaryIngestError(
                GrpcStatus::deadline_exceeded(format!(
                    "InsertRecords attempt timed out after {timeout_ms} ms"
                )),
            ))
        });

        if let Err(err) = &result {
            let invalidate_timeout = attempt_timeout.saturating_sub(attempt_started.elapsed());
            if err.is_auth_rejection()
                && tokio::time::timeout(invalidate_timeout, headers_provider.invalidate())
                    .await
                    .is_err()
            {
                warn!(
                    table_name = %self.table_name,
                    timeout_ms,
                    "Headers provider invalidation timed out; preserving auth rejection"
                );
            }
        }
        result
    }

    async fn send_once(
        &self,
        request: InsertRecordsRequest,
        headers_provider: &dyn HeadersProvider,
    ) -> ZerobusResult<()> {
        let headers = headers_provider.get_headers().await?;
        let mut request = tonic::Request::new(request);
        *request.metadata_mut() = grpc_metadata_from_headers(headers, &self.table_name)?;
        // Asking the source on every attempt picks up rotated TLS certificates.
        let mut channel = self.channel_source.client().await?.client;
        channel
            .insert_records(request)
            .await
            .map_err(|status| ZerobusError::UnaryIngestError(GrpcStatus::from_tonic(&status)))?;
        Ok(())
    }
}

/// Builds the `records_json` body: the records joined into one JSON array.
/// Returns `None` for an empty batch, which is not sent.
///
/// The server limits the whole body, so the commas and brackets count, and a
/// body exactly at the limit passes. The size is added up while the records are
/// converted, and the build stops at the first record that takes the body over
/// `max_payload_bytes`, so the rest of the iterator is never pulled. Validation,
/// which parses every record, runs only after the whole body is within the
/// limit.
#[allow(clippy::result_large_err)]
fn build_request_body<I, T>(records: I, max_payload_bytes: usize) -> ZerobusResult<Option<Vec<u8>>>
where
    I: IntoIterator<Item = T>,
    T: Into<PreparedInput>,
{
    let mut texts = Vec::new();
    // Starts at 2 for the brackets; each record after the first adds a comma.
    let mut body_len = 2usize;
    for (index, record) in records.into_iter().enumerate() {
        let record = json_record(index, record.into())?;
        body_len += record.len() + usize::from(index > 0);
        if body_len > max_payload_bytes {
            return Err(ZerobusError::InvalidArgument(format!(
                "Ingest payload too large: {body_len} bytes (the records joined into a JSON array) after record {index} exceeds the configured limit of {max_payload_bytes} bytes"
            )));
        }
        texts.push(record);
    }
    if texts.is_empty() {
        return Ok(None);
    }

    texts.iter().enumerate().try_for_each(|(index, record)| {
        validate_json_object(record).map_err(|problem| {
            ZerobusError::InvalidArgument(format!(
                "record {index} is not a single JSON object: {problem}"
            ))
        })
    })?;

    let mut body = Vec::with_capacity(body_len);
    body.push(b'[');
    texts.iter().enumerate().for_each(|(index, record)| {
        if index > 0 {
            body.push(b',');
        }
        body.extend_from_slice(record.as_bytes());
    });
    body.push(b']');
    debug_assert_eq!(body.len(), body_len);
    Ok(Some(body))
}

/// Extracts the JSON text of record `index`, or fails if it is not a JSON record.
#[allow(clippy::result_large_err)]
fn json_record(index: usize, record: PreparedInput) -> ZerobusResult<String> {
    match record {
        PreparedInput::Ready(EncodedRecord::Json(json)) => Ok(json),
        _ => Err(ZerobusError::InvalidArgument(format!(
            "record {index}: unary clients accept only JSON records"
        ))),
    }
}

/// Checks that `record` is exactly one valid JSON object. Joining records
/// removes their boundaries, so `{"a":1},{"a":2}` would otherwise become two
/// rows. Field names and types are checked by the server.
fn validate_json_object(record: &str) -> Result<(), String> {
    match record
        .trim_start_matches([' ', '\t', '\n', '\r'])
        .as_bytes()
        .first()
    {
        None => return Err("it is empty".to_string()),
        Some(b'{') => {}
        Some(_) => return Err("it does not start with '{'".to_string()),
    }
    serde_json::from_str::<serde::de::IgnoredAny>(record)
        .map(|_| ())
        .map_err(|e| e.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::headers_provider::tests::MockTokenEndpoint;
    use crate::{IdpTokenSupplier, JsonString, JsonValue, ProtoBytes, UnaryClientBuilder};

    fn invalid_argument(result: ZerobusResult<Option<Vec<u8>>>) -> String {
        match result {
            Err(ZerobusError::InvalidArgument(msg)) => msg,
            other => panic!("expected InvalidArgument, got {other:?}"),
        }
    }

    fn body(records: Vec<PreparedInput>) -> ZerobusResult<Option<Vec<u8>>> {
        build_request_body(records, usize::MAX)
    }

    #[tokio::test(start_paused = true)]
    async fn unary_ingest_event_and_span_are_trace() {
        use std::collections::HashMap;
        use std::sync::Mutex;
        use tracing::field::{Field, Visit};
        use tracing::level_filters::LevelFilter;
        use tracing::span::{Attributes, Id};
        use tracing::{Event, Level, Subscriber};
        use tracing_subscriber::layer::{Context, Layer, SubscriberExt};

        struct FailingHeaders;
        #[async_trait::async_trait]
        impl HeadersProvider for FailingHeaders {
            async fn get_headers(&self) -> ZerobusResult<HashMap<&'static str, String>> {
                Err(ZerobusError::TokenFetchError("test failure".into()))
            }
        }
        #[derive(Default)]
        struct EventFields {
            message: String,
            table_name: String,
            backoff_ms: Option<u64>,
        }
        impl Visit for EventFields {
            fn record_u64(&mut self, field: &Field, value: u64) {
                if field.name() == "backoff_ms" {
                    self.backoff_ms = Some(value);
                }
            }

            fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
                match field.name() {
                    "message" => self.message = format!("{value:?}"),
                    "table_name" => self.table_name = format!("{value:?}"),
                    _ => {}
                }
            }
        }
        struct RetryDelay {
            level: Level,
            table_name: String,
            backoff_ms: Option<u64>,
        }
        struct Capture {
            trace_items: Arc<Mutex<Vec<(&'static str, Level)>>>,
            warnings: Arc<Mutex<Vec<(Level, String)>>>,
            retry_delays: Arc<Mutex<Vec<RetryDelay>>>,
        }
        impl<S: Subscriber> Layer<S> for Capture {
            fn on_event(&self, event: &Event<'_>, _: Context<'_, S>) {
                let mut fields = EventFields::default();
                event.record(&mut fields);
                if fields.message.contains("Sending InsertRecords") {
                    self.trace_items
                        .lock()
                        .unwrap()
                        .push(("event", *event.metadata().level()));
                } else if fields.message.contains("InsertRecords attempt failed") {
                    self.warnings
                        .lock()
                        .unwrap()
                        .push((*event.metadata().level(), fields.table_name));
                } else if fields.message.contains("Retrying after a failed attempt") {
                    self.retry_delays.lock().unwrap().push(RetryDelay {
                        level: *event.metadata().level(),
                        table_name: fields.table_name,
                        backoff_ms: fields.backoff_ms,
                    });
                }
            }
            fn on_new_span(&self, span: &Attributes<'_>, _: &Id, _: Context<'_, S>) {
                if span.metadata().name() == "ingest_records" {
                    self.trace_items
                        .lock()
                        .unwrap()
                        .push(("span", *span.metadata().level()));
                }
            }
        }

        let sdk = crate::ZerobusSdk::new_with_config(
            "http://localhost:1234".into(),
            "http://localhost:5678".into(),
            "12345".into(),
            Arc::new(crate::tls_config::SecureTlsConfig::new()),
            None,
            Arc::from(crate::DEFAULT_SDK_IDENTIFIER),
            true,
            crate::token_cache::DEFAULT_REFRESH_BUFFER,
            true,
        );
        let client = sdk
            .unary_client_builder()
            .table("cat.sch.tbl")
            .headers_provider(Arc::new(FailingHeaders))
            .json()
            .recovery(true)
            .recovery_retries(1)
            .recovery_backoff_ms(100)
            .build()
            .await
            .unwrap();
        for (filter, expected) in [(LevelFilter::DEBUG, 0), (LevelFilter::TRACE, 2)] {
            let captured = Arc::new(Mutex::new(Vec::new()));
            let warnings = Arc::new(Mutex::new(Vec::new()));
            let retry_delays = Arc::new(Mutex::new(Vec::new()));
            let subscriber = tracing_subscriber::registry().with(
                Capture {
                    trace_items: captured.clone(),
                    warnings: warnings.clone(),
                    retry_delays: retry_delays.clone(),
                }
                .with_filter(filter),
            );
            let guard = tracing::subscriber::set_default(subscriber);
            let started = tokio::time::Instant::now();
            assert!(client.ingest_record(JsonString("{}".into())).await.is_err());
            let elapsed = started.elapsed();
            drop(guard);
            assert_eq!(
                *warnings.lock().unwrap(),
                vec![(Level::WARN, "cat.sch.tbl".to_string()); 2]
            );
            let retry_delays = retry_delays.lock().unwrap();
            assert_eq!(retry_delays.len(), 1);
            assert_eq!(retry_delays[0].level, Level::DEBUG);
            assert_eq!(retry_delays[0].table_name, "cat.sch.tbl");
            let backoff_ms = retry_delays[0].backoff_ms.unwrap();
            assert!((100..200).contains(&backoff_ms));
            assert_eq!(elapsed, Duration::from_millis(backoff_ms));
            let captured = captured.lock().unwrap();
            assert_eq!(captured.len(), expected);
            assert!(captured.iter().all(|(_, level)| *level == Level::TRACE));
            if expected == 2 {
                assert!(captured.iter().any(|(kind, _)| *kind == "span"));
                assert!(captured.iter().any(|(kind, _)| *kind == "event"));
            }
        }
    }

    #[test]
    fn joins_records_into_one_json_array() {
        let records: Vec<PreparedInput> = vec![
            JsonString(r#"{"id":1}"#.to_string()).into(),
            r#" {"id":2} "#.to_string().into(),
            JsonValue(serde_json::json!({"id": 3})).into(),
        ];
        let body = body(records).unwrap().unwrap();
        assert_eq!(body, br#"[{"id":1}, {"id":2} ,{"id":3}]"#);
        let parsed: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(parsed.as_array().unwrap().len(), 3);
    }

    #[test]
    fn empty_batch_builds_no_body() {
        assert!(body(Vec::new()).unwrap().is_none());
    }

    #[test]
    fn non_json_record_is_rejected_with_its_index() {
        let records: Vec<PreparedInput> = vec![
            JsonString("{}".to_string()).into(),
            ProtoBytes(vec![1, 2]).into(),
        ];
        assert_eq!(
            invalid_argument(body(records)),
            "record 1: unary clients accept only JSON records"
        );
    }

    #[test]
    fn invalid_records_are_rejected_with_their_index() {
        for (record, problem) in [
            ("", "it is empty"),
            ("[1]", "it does not start with '{'"),
            (r#"{"a":}"#, "expected value"),
            (r#"{"a":1},{"a":2}"#, "trailing characters"),
        ] {
            let records: Vec<PreparedInput> = vec![
                JsonString("{}".to_string()).into(),
                JsonString(record.to_string()).into(),
            ];
            let msg = invalid_argument(body(records));
            assert!(
                msg.starts_with("record 1 is not a single JSON object: ") && msg.contains(problem),
                "{record:?}: {msg}"
            );
        }
    }

    #[test]
    fn size_limit_is_checked_before_records_are_parsed() {
        let records: Vec<PreparedInput> = vec![JsonString("{not json".to_string()).into()];
        let msg = invalid_argument(build_request_body(records, 5));
        assert_eq!(
            msg,
            "Ingest payload too large: 11 bytes (the records joined into a JSON array) after record 0 exceeds the configured limit of 5 bytes"
        );
    }

    #[test]
    fn size_limit_counts_the_whole_body() {
        // `[{},{}]` is 7 bytes: 4 record bytes, 1 comma, 2 brackets.
        let records = || -> Vec<PreparedInput> {
            vec![
                JsonString("{}".to_string()).into(),
                JsonString("{}".to_string()).into(),
            ]
        };
        assert!(build_request_body(records(), 7).unwrap().is_some());
        let msg = invalid_argument(build_request_body(records(), 6));
        assert_eq!(
            msg,
            "Ingest payload too large: 7 bytes (the records joined into a JSON array) after record 1 exceeds the configured limit of 6 bytes"
        );
    }

    #[test]
    fn an_iterator_over_the_limit_is_not_read_past_the_failing_record() {
        let pulled = std::cell::Cell::new(0);
        let records = (0..1000).map(|_| {
            pulled.set(pulled.get() + 1);
            JsonString("x".repeat(10))
        });

        let msg = invalid_argument(build_request_body(records, 25));

        assert_eq!(pulled.get(), 3, "records 0 and 1 fit, record 2 exceeds");
        assert_eq!(
            msg,
            "Ingest payload too large: 34 bytes (the records joined into a JSON array) after record 2 exceeds the configured limit of 25 bytes"
        );
    }

    /// Two calls rejected with the same token: each call has its own provider,
    /// so the second call's rejection doesn't drop the token that the first
    /// call's retry already minted. One shared provider would reject that newer
    /// token too and mint a third.
    #[tokio::test]
    async fn concurrent_rejections_of_one_token_mint_one_new_token() {
        assert_concurrent_rejections_mint_one_new_token(|b| b.oauth("id", "secret")).await;
    }

    /// Like [`concurrent_rejections_of_one_token_mint_one_new_token`], with
    /// federated auth. The mock token endpoint answers the token exchange too.
    #[tokio::test]
    async fn concurrent_federated_rejections_of_one_token_mint_one_new_token() {
        let supplier =
            IdpTokenSupplier::new(Arc::new(|| Box::pin(async { Ok("idp-jwt".to_string()) })));
        assert_concurrent_rejections_mint_one_new_token(|b| b.federated_auth(supplier, None)).await;
    }

    async fn assert_concurrent_rejections_mint_one_new_token(
        auth: impl FnOnce(UnaryClientBuilder<'_>) -> UnaryClientBuilder<'_>,
    ) {
        let mock = MockTokenEndpoint::start();
        let sdk = crate::ZerobusSdk::new_with_config(
            "http://localhost:1234".to_string(),
            mock.base_url.clone(),
            "12345".to_string(),
            Arc::new(crate::tls_config::SecureTlsConfig::new()),
            None,
            Arc::from(crate::DEFAULT_SDK_IDENTIFIER),
            true,
            crate::token_cache::DEFAULT_REFRESH_BUFFER,
            true,
        );
        let client = auth(sdk.unary_client_builder().table("cat.sch.tbl"))
            .json()
            .build()
            .await
            .unwrap();
        let (first, second) = (
            (client.headers_provider_factory)(),
            (client.headers_provider_factory)(),
        );

        let sent = first.get_headers().await.unwrap();
        assert_eq!(second.get_headers().await.unwrap(), sent);
        first.invalidate().await;
        let retried = first.get_headers().await.unwrap();
        second.invalidate().await;

        assert_eq!(second.get_headers().await.unwrap(), retried);
        assert_ne!(retried, sent);
        assert_eq!(mock.mint_count(), 2);
    }

    #[test]
    fn size_limit_counts_bytes_not_chars() {
        // `[{"a":"é"}]` is 11 chars but 12 bytes: `é` is 2 bytes in UTF-8.
        let records =
            || -> Vec<PreparedInput> { vec![JsonString(r#"{"a":"é"}"#.to_string()).into()] };
        assert!(build_request_body(records(), 12).unwrap().is_some());
        let msg = invalid_argument(build_request_body(records(), 11));
        assert!(
            msg.contains("12 bytes") && msg.contains("limit of 11 bytes"),
            "{msg}"
        );
    }

    #[test]
    fn client_is_send_and_sync() {
        fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<UnaryClient>();
    }
}
