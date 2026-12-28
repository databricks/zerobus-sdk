use crate::grpc_status::{GrpcCode, GrpcStatus};
use thiserror::Error;
#[cfg(feature = "arrow-flight")]
use tonic_types::StatusExt;

/// The `google.rpc.ErrorInfo.reason` the Zerobus server sets on a schema
/// validation failure. Presence of this reason (in the gRPC status details) is
/// what distinguishes a schema mismatch from any other `InvalidArgument`.
#[cfg(feature = "arrow-flight")]
const SCHEMA_VALIDATION_REASON: &str = "SCHEMA_VALIDATION_FAILED";

/// The `google.rpc.ErrorInfo.domain` the Zerobus server scopes its schema
/// validation detail under. Requiring the domain (in addition to the reason)
/// before specializing keeps an unrelated status that happens to reuse the same
/// reason token from being misclassified as a schema mismatch. An empty domain
/// is accepted for forward-compatibility with servers that omit it.
#[cfg(feature = "arrow-flight")]
const SCHEMA_VALIDATION_DOMAIN: &str = "zerobus.databricks.com";

/// A machine-readable cause of a schema-validation rejection, reported by the
/// server in the gRPC `ErrorInfo` metadata (as stable string tokens) and
/// decoded here into typed variants.
///
/// A single rejection can carry several distinct causes at once (see
/// [`ZerobusError::InvalidSchema`]). The SDK reports the raw causes and does
/// not interpret them: whether a given mismatch is recoverable — e.g. by
/// re-resolving the table schema and rebuilding the stream — is a caller-side
/// policy decision.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum SchemaValidationCause {
    /// The client sent a field that does not exist in the Delta table schema
    /// (e.g. a column was dropped from the table).
    FieldNotInTable,
    /// The client omitted a non-nullable Delta column (e.g. a required column
    /// was added to the table).
    MissingRequiredColumn,
    /// The client's fields do not follow the Delta schema column order.
    FieldOutOfOrder,
    /// A client field's type is incompatible with the Delta column type.
    TypeIncompatible,
    /// The client field count does not match the Delta schema.
    FieldCountMismatch,
    /// A cause token the server sent that this SDK version does not recognize.
    /// Carries the raw wire token so newer server causes are surfaced rather
    /// than silently dropped.
    Unknown(String),
}

impl SchemaValidationCause {
    /// Decode a wire token (as sent in the server's `ErrorInfo` metadata) into
    /// a typed cause. Unrecognized tokens map to [`SchemaValidationCause::Unknown`].
    #[cfg(feature = "arrow-flight")]
    fn from_wire(token: &str) -> Self {
        match token {
            "FIELD_NOT_IN_TABLE" => SchemaValidationCause::FieldNotInTable,
            "MISSING_REQUIRED_COLUMN" => SchemaValidationCause::MissingRequiredColumn,
            "FIELD_OUT_OF_ORDER" => SchemaValidationCause::FieldOutOfOrder,
            "TYPE_INCOMPATIBLE" => SchemaValidationCause::TypeIncompatible,
            "FIELD_COUNT_MISMATCH" => SchemaValidationCause::FieldCountMismatch,
            other => SchemaValidationCause::Unknown(other.to_string()),
        }
    }
}

/// Represents all possible errors that can occur when using Zerobus.
#[derive(Error, Debug, Clone)]
#[non_exhaustive]
pub enum ZerobusError {
    /// Returned when the client failed to open a gRPC channel to the Zerobus endpoint.
    #[error("Failed to open a channel: {0}.")]
    ChannelCreationError(String),
    /// Returned when the client failed to create a stream.
    #[error("Failed to create stream: {0}.")]
    CreateStreamError(GrpcStatus),
    /// Returned when TLS handshake failed during connection setup.
    #[error("Failed to establish TLS connection.")]
    FailedToEstablishTlsConnectionError,
    /// Returned when the specified Zerobus endpoint is in invalid format.
    #[error("The specified Zerobus endpoint is in invalid format: {0}.")]
    InvalidZerobusEndpointError(String),
    /// Returned when the specified Unity Catalog table name is invalid.
    #[error("Specified UC table name is invalid: {0}.")]
    InvalidTableName(String),
    /// Returned when the specified Unity Catalog endpoint is in invalid format.
    #[error("Specified UC endpoint is in invalid format: {0}.")]
    InvalidUCEndpointError(String),
    /// Returned when the specified Unity Catalog token is invalid.
    #[error("Specified UC token is in invalid format: {0}.")]
    InvalidUCTokenError(String),
    /// Returned when the OAuth token endpoint rejects a token request with a
    /// non-temporary 4xx status. No token was returned, so the problem is the
    /// request (for example a wrong client secret or table name), not a
    /// malformed token. Non-retryable.
    #[error("Token request rejected: {0}.")]
    TokenRequestRejectedError(String),
    /// Returned when the stream is closed, usually by a transport or server
    /// failure; retryability follows the carried gRPC status. Ingest after the
    /// caller's `close()` returns [`ZerobusError::InvalidStateError`] instead.
    #[error("Stream is closed: {0}")]
    StreamClosedError(GrpcStatus),
    /// Returned when the client provided an invalid argument.
    #[error("Invalid argument: {0}.")]
    InvalidArgument(String),
    /// Returned when the server rejected the stream because the client's Arrow
    /// schema does not match the target Delta table (e.g. a column was added to
    /// or dropped from the table). Distinguished from the generic
    /// [`ZerobusError::CreateStreamError`] via the structured `ErrorInfo` the
    /// server attaches to the gRPC status.
    ///
    /// `causes` carries the raw, machine-readable causes the server reported
    /// (e.g. [`SchemaValidationCause::FieldNotInTable`]); a single rejection can
    /// list several. The SDK deliberately does not interpret them: whether a
    /// mismatch is recoverable — e.g. by re-resolving the table schema and
    /// rebuilding the stream — is a caller-side policy decision. Per-field
    /// detail (offending column names) is carried in `message` for diagnostics,
    /// not structurally. `error_code` is the server's numeric Shinkansen code
    /// (e.g. `"8001"`) when present, useful for telemetry correlation. This
    /// error is not SDK-retryable, since the SDK holds a fixed schema and its
    /// recovery loop would re-send the same rejected schema.
    ///
    /// `#[non_exhaustive]` so additional server-reported detail (e.g. the gRPC
    /// code or domain) can be added later without a breaking change.
    #[error("Arrow schema does not match the target table: {message}.")]
    #[non_exhaustive]
    InvalidSchema {
        message: String,
        causes: Vec<SchemaValidationCause>,
        error_code: Option<String>,
    },
    /// Returned when the server returned an unexpected response.
    #[error("Unexpected response from server. Response: {0}")]
    UnexpectedStreamResponseError(String),
    /// Returned when the stream is in an invalid state for a requested operation.
    #[error("Stream is in invalid state: {0}")]
    InvalidStateError(String),
    /// Returned when a connection or setup operation times out.
    #[error("Connection timeout: {0}")]
    ConnectionTimeout(String),
    /// Returned when OAuth token fetching fails due to network or server errors.
    #[error("Token fetch failed: {0}")]
    TokenFetchError(String),
    /// Returned when the OAuth token endpoint responded with HTTP 408 (Request
    /// Timeout) or 429 (Too Many Requests): a temporary condition, so the SDK
    /// treats this as retryable (see [`is_retryable`](Self::is_retryable)).
    ///
    /// Only the SDK's token fetch produces this variant. A custom
    /// `HeadersProvider` cannot construct it because it is `#[non_exhaustive]`.
    ///
    /// `retry_after` is the wait requested by the `Retry-After` header, capped
    /// at 60 s. If the header is missing or unusable, it is `None` and the
    /// normal backoff applies. A retry waits between the larger of the hint and
    /// `recovery_backoff_ms` and twice that value. At the cap, the default
    /// 2 s backoff gives a wait of 60 to 120 s per retry.
    ///
    /// The default four retries of a first stream open or unary call can add up
    /// to 8 minutes of backoff, excluding attempt time. A lost gRPC stream can
    /// also wait once before its first reconnect. Lower `create_retries` for a
    /// first open or `recovery_retries` for recovery and unary calls to fail
    /// sooner. A caller of a standalone token function must wait the hint
    /// itself, when present.
    #[error(
        "Token endpoint returned {status} {reason}; {retry}",
        reason = status_reason(*status),
        retry = token_retry_description(*retry_after)
    )]
    #[non_exhaustive]
    TokenTemporarilyUnavailable {
        /// The HTTP status of the token response (408 or 429).
        status: u16,
        /// The `Retry-After` wait from the response, capped at 60 seconds;
        /// `None` when the header was missing or unusable.
        retry_after: Option<std::time::Duration>,
    },
    /// Returned when fetching a table's schema from the Unity Catalog REST API
    /// fails: a network error, a non-success HTTP status, or an unusable
    /// response body. `status` is the HTTP status of a non-success response
    /// (e.g. 401 means the token needs refreshing). `retryable` reflects
    /// whether the failure is transient (network error, 5xx except 501, 408, or
    /// 429) and drives [`is_retryable`](Self::is_retryable).
    #[error("Failed to fetch table schema: {message}")]
    #[non_exhaustive]
    SchemaFetchError {
        message: String,
        status: Option<u16>,
        retryable: bool,
    },
    /// Returned when Avro schema parsing fails (e.g., malformed JSON schema).
    #[cfg(feature = "avro")]
    #[error("Avro schema parse failed: {0}")]
    AvroSchemaParseError(String),
    /// Returned when Avro record encoding fails (e.g., type mismatch with schema).
    #[cfg(feature = "avro")]
    #[error("Avro record encoding failed: {0}")]
    AvroEncodingError(String),
    /// Returned when a unary `InsertRecords` call failed with a gRPC status, or
    /// when an attempt timed out (`DeadlineExceeded`).
    #[error("InsertRecords failed: {0}")]
    UnaryIngestError(GrpcStatus),
}

/// The HTTP reason phrase for the statuses the token endpoint can return with
/// a retryable temporary error. Unknown statuses fall back to a generic phrase.
fn status_reason(status: u16) -> &'static str {
    match status {
        408 => "Request Timeout",
        429 => "Too Many Requests",
        _ => "Error",
    }
}

/// The retry part of the error text: "retry after N s" for a hint, else
/// "retry later".
fn token_retry_description(retry_after: Option<std::time::Duration>) -> String {
    match retry_after {
        // The SDK only builds whole-second hints (see `parse_retry_after`).
        Some(delay) => format!("retry after {} s", delay.as_secs()),
        None => "retry later".to_string(),
    }
}

/// List of gRPC status codes that indicate unretriable errors.
///
/// `FailedPrecondition` means the server is not in the state the operation
/// requires, for example when ingestion is blocked for the workspace. A
/// reconnect cannot change that state, so retrying only delays the same
/// failure.
const UNRETRIABLE_STATUS_CODES: &[GrpcCode] = &[
    GrpcCode::InvalidArgument,
    GrpcCode::Unauthenticated,
    GrpcCode::PermissionDenied,
    GrpcCode::OutOfRange,
    GrpcCode::Unimplemented,
    GrpcCode::NotFound,
    GrpcCode::FailedPrecondition,
];

impl ZerobusError {
    /// Returns the gRPC status that this error keeps, or `None`. A `None` does
    /// not prove the error was local: some variants, such as `InvalidArgument`
    /// and `InvalidSchema`, are built from a status and keep no copy of it.
    pub fn grpc_status(&self) -> Option<&GrpcStatus> {
        match self {
            ZerobusError::CreateStreamError(status)
            | ZerobusError::StreamClosedError(status)
            | ZerobusError::UnaryIngestError(status) => Some(status),
            _ => None,
        }
    }

    /// The delay the server asked for before a retry: the `RetryInfo` of a
    /// `ResourceExhausted` status, or the `Retry-After` header of a token
    /// endpoint 408/429 response (see
    /// [`TokenTemporarilyUnavailable`](Self::TokenTemporarilyUnavailable)).
    pub(crate) fn server_retry_delay(&self) -> Option<std::time::Duration> {
        match self {
            ZerobusError::CreateStreamError(status)
            | ZerobusError::StreamClosedError(status)
            | ZerobusError::UnaryIngestError(status)
                if status.code() == GrpcCode::ResourceExhausted =>
            {
                status.retry_delay()
            }
            ZerobusError::TokenTemporarilyUnavailable { retry_after, .. } => *retry_after,
            _ => None,
        }
    }

    /// Classify a `tonic::Status` returned by the server during stream setup.
    ///
    /// If the server attached a schema-validation `ErrorInfo` detail (reason
    /// `SCHEMA_VALIDATION_FAILED` scoped to the `zerobus.databricks.com`
    /// domain), returns [`ZerobusError::InvalidSchema`] carrying the structured
    /// `causes` the server reported.
    /// Otherwise falls back to [`ZerobusError::CreateStreamError`], preserving
    /// the original status (and its gRPC code) for retry/auth classification.
    #[cfg(feature = "arrow-flight")]
    pub(crate) fn from_setup_status(status: tonic::Status) -> Self {
        if let Some(info) = status.get_details_error_info() {
            // Require both the reason and the server's domain (empty domain
            // accepted for forward-compat) so an unrelated status reusing the
            // reason token is not misread as a schema mismatch.
            let domain_ok = info.domain == SCHEMA_VALIDATION_DOMAIN || info.domain.is_empty();
            if info.reason == SCHEMA_VALIDATION_REASON && domain_ok {
                // Comma-separated tokens; an absent key means no causes.
                let causes = info
                    .metadata
                    .get("causes")
                    .map(|v| {
                        v.split(',')
                            .filter(|s| !s.is_empty())
                            .map(SchemaValidationCause::from_wire)
                            .collect()
                    })
                    .unwrap_or_default();
                return ZerobusError::InvalidSchema {
                    message: status.message().to_string(),
                    causes,
                    error_code: info.metadata.get("error_code").cloned(),
                };
            }
        }
        ZerobusError::CreateStreamError(GrpcStatus::from_tonic(&status))
    }

    /// Determines whether this error can be automatically recovered by a retry.
    ///
    /// Retryable errors typically indicate transient issues like network failures or
    /// temporary server problems. Non-retryable errors indicate permanent issues like
    /// authentication failures or invalid configurations that require manual intervention.
    ///
    /// # Returns
    ///
    /// `true` if the SDK should attempt automatic recovery, `false` otherwise.
    pub fn is_retryable(&self) -> bool {
        match self {
            ZerobusError::InvalidArgument(_) => false,
            ZerobusError::InvalidSchema { .. } => false,
            ZerobusError::StreamClosedError(status) => {
                !UNRETRIABLE_STATUS_CODES.contains(&status.code())
            }
            ZerobusError::CreateStreamError(status) => {
                !UNRETRIABLE_STATUS_CODES.contains(&status.code())
            }
            ZerobusError::ChannelCreationError(_) => true,
            ZerobusError::FailedToEstablishTlsConnectionError => true,
            ZerobusError::InvalidZerobusEndpointError(_) => false,
            ZerobusError::InvalidTableName(_) => false,
            ZerobusError::InvalidUCEndpointError(_) => false,
            ZerobusError::InvalidUCTokenError(_) => false,
            ZerobusError::TokenRequestRejectedError(_) => false,
            ZerobusError::UnexpectedStreamResponseError(_) => true,
            ZerobusError::InvalidStateError(_) => false,
            ZerobusError::ConnectionTimeout(_) => true,
            ZerobusError::TokenFetchError(_) => true,
            ZerobusError::TokenTemporarilyUnavailable { .. } => true,
            ZerobusError::SchemaFetchError { retryable, .. } => *retryable,
            #[cfg(feature = "avro")]
            ZerobusError::AvroSchemaParseError(_) => false,
            #[cfg(feature = "avro")]
            ZerobusError::AvroEncodingError(_) => false,
            ZerobusError::UnaryIngestError(status) => {
                !UNRETRIABLE_STATUS_CODES.contains(&status.code())
            }
        }
    }

    /// Reports whether this is a server-side authentication/authorization
    /// rejection (as opposed to a transient or unrelated failure). Used to
    /// decide when to invalidate cached credentials so the next attempt
    /// re-derives them.
    pub(crate) fn is_auth_rejection(&self) -> bool {
        matches!(
            self,
            ZerobusError::CreateStreamError(status)
                | ZerobusError::StreamClosedError(status)
                | ZerobusError::UnaryIngestError(status)
                if matches!(
                    status.code(),
                    GrpcCode::Unauthenticated | GrpcCode::PermissionDenied
                )
        )
    }
}

/// Applies the initial-connection retry policy without changing global error
/// classification. An auth rejection may use one retry from the caller's retry
/// budget so a stale credential can be refreshed; subsequent auth rejections remain
/// terminal.
///
/// `retries_enabled` says whether this attempt may be retried at all. For the first
/// open of a stream it is `effective_create_retries() > 0`: an explicit
/// `create_retries` decides even when `recovery` is off, and when unset the first open
/// retries only with `recovery` on and `recovery_retries > 0`. For a unary call it is
/// `recovery`.
///
/// Used for the first open of a stream on both transports and for every unary call,
/// so their credential-refresh behavior stays identical. Stream reconnect paths
/// apply their own retry and credential-refresh policies.
pub(crate) fn should_retry_initial_connection(
    error: &ZerobusError,
    retries_enabled: bool,
    auth_retry_available: &mut bool,
) -> bool {
    if !retries_enabled {
        return false;
    }

    if error.is_retryable() {
        return true;
    }

    if error.is_auth_rejection() && *auth_retry_available {
        *auth_retry_available = false;
        return true;
    }

    false
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn closed_stream_retryability_depends_on_cause() {
        let user_close = ZerobusError::InvalidStateError("Stream is closed".into());
        assert!(!user_close.is_retryable());
        assert!(ZerobusError::StreamClosedError(GrpcStatus::unavailable("lost")).is_retryable());
        assert!(
            !ZerobusError::StreamClosedError(GrpcStatus::permission_denied("denied"))
                .is_retryable()
        );
    }

    #[test]
    fn initial_connection_auth_retry_is_one_shot() {
        let unauthenticated =
            ZerobusError::CreateStreamError(GrpcStatus::unauthenticated("stale token"));
        let permission_denied =
            ZerobusError::CreateStreamError(GrpcStatus::permission_denied("stale token"));
        let mut auth_retry_available = true;

        assert!(should_retry_initial_connection(
            &unauthenticated,
            true,
            &mut auth_retry_available
        ));
        assert!(!auth_retry_available);
        assert!(!should_retry_initial_connection(
            &permission_denied,
            true,
            &mut auth_retry_available
        ));
        assert!(!unauthenticated.is_retryable());
        assert!(!permission_denied.is_retryable());
    }

    #[test]
    fn initial_connection_auth_retry_requires_recovery_and_budget() {
        let auth_error =
            ZerobusError::CreateStreamError(GrpcStatus::unauthenticated("stale token"));
        let permanent_error =
            ZerobusError::CreateStreamError(GrpcStatus::invalid_argument("bad schema"));

        let mut auth_retry_available = true;
        assert!(!should_retry_initial_connection(
            &auth_error,
            false,
            &mut auth_retry_available
        ));
        assert!(auth_retry_available);

        let mut no_retry_budget = false;
        assert!(!should_retry_initial_connection(
            &auth_error,
            true,
            &mut no_retry_budget
        ));

        let mut auth_retry_available = true;
        assert!(!should_retry_initial_connection(
            &permanent_error,
            true,
            &mut auth_retry_available
        ));
        assert!(auth_retry_available);
    }

    #[test]
    fn auth_rejection_classification() {
        assert!(
            ZerobusError::CreateStreamError(GrpcStatus::unauthenticated("x")).is_auth_rejection()
        );
        assert!(
            ZerobusError::CreateStreamError(GrpcStatus::permission_denied("x")).is_auth_rejection()
        );
        assert!(
            ZerobusError::StreamClosedError(GrpcStatus::unauthenticated("x")).is_auth_rejection()
        );
        // Non-auth gRPC codes are not rejections.
        assert!(!ZerobusError::CreateStreamError(GrpcStatus::internal("x")).is_auth_rejection());
        assert!(!ZerobusError::CreateStreamError(GrpcStatus::unavailable("x")).is_auth_rejection());
        // Other variants are never auth rejections.
        assert!(!ZerobusError::TokenFetchError("x".to_string()).is_auth_rejection());
    }

    /// `FailedPrecondition` says the system is not in the state the operation
    /// requires, so no retry path — stream setup, a lost stream, or a unary
    /// call — may retry it. It is also not an auth rejection, so the one-shot
    /// credential refresh must not spend a retry on it either.
    #[test]
    fn failed_precondition_is_not_retryable() {
        let status = GrpcStatus::new(GrpcCode::FailedPrecondition, "workspace blocked");
        for err in [
            ZerobusError::CreateStreamError(status.clone()),
            ZerobusError::StreamClosedError(status.clone()),
            ZerobusError::UnaryIngestError(status),
        ] {
            assert!(!err.is_retryable(), "{err:?}");
            assert!(!err.is_auth_rejection(), "{err:?}");
        }
    }

    #[test]
    fn unary_ingest_error_is_classified_like_stream_setup_errors() {
        use ZerobusError::UnaryIngestError;
        assert!(UnaryIngestError(GrpcStatus::unavailable("x")).is_retryable());
        assert!(UnaryIngestError(GrpcStatus::deadline_exceeded("x")).is_retryable());
        assert!(UnaryIngestError(GrpcStatus::internal("x")).is_retryable());
        assert!(!UnaryIngestError(GrpcStatus::invalid_argument("x")).is_retryable());
        assert!(!UnaryIngestError(GrpcStatus::new(GrpcCode::NotFound, "x")).is_retryable());

        assert!(UnaryIngestError(GrpcStatus::unauthenticated("x")).is_auth_rejection());
        assert!(UnaryIngestError(GrpcStatus::permission_denied("x")).is_auth_rejection());
        assert!(!UnaryIngestError(GrpcStatus::internal("x")).is_auth_rejection());
        assert!(!UnaryIngestError(GrpcStatus::unauthenticated("x")).is_retryable());
        assert!(!UnaryIngestError(GrpcStatus::permission_denied("x")).is_retryable());

        let mut auth_retry_available = true;
        let rejection = UnaryIngestError(GrpcStatus::unauthenticated("stale token"));
        assert!(should_retry_initial_connection(
            &rejection,
            true,
            &mut auth_retry_available
        ));
        assert!(!should_retry_initial_connection(
            &rejection,
            true,
            &mut auth_retry_available
        ));
    }

    /// The language bindings surface `ZerobusError::to_string()`. Pins the full
    /// message of the two stream status-carrying variants to the text that the
    /// `tonic::Status`-based variants produced, so the move to `GrpcStatus`
    /// does not change the strings users see.
    #[test]
    fn status_variant_messages_match_the_tonic_based_text() {
        for code in [
            tonic::Code::Unavailable,
            tonic::Code::Unauthenticated,
            tonic::Code::DeadlineExceeded,
        ] {
            for message in ["", "Service unavailable"] {
                let tonic_status = tonic::Status::new(code, message);
                let status = GrpcStatus::from_tonic(&tonic_status);

                assert_eq!(
                    ZerobusError::CreateStreamError(status.clone()).to_string(),
                    format!("Failed to create stream: {tonic_status}.")
                );
                assert_eq!(
                    ZerobusError::StreamClosedError(status).to_string(),
                    format!("Stream is closed: {tonic_status}")
                );
            }
        }
    }

    /// Pins the cross-crate invariant the Arrow path relies on: `FlightError ->
    /// tonic::Status` via `From` (used by `GrpcStatus::from_flight_error`)
    /// preserves the inner gRPC code (unlike
    /// `Status::from_error`, which flattens it to `Unknown`). A future
    /// `arrow-flight` change to that `From` impl fails here instead of silently
    /// disabling Arrow auth-rejection detection.
    #[cfg(feature = "arrow-flight")]
    #[test]
    fn auth_rejection_survives_flight_error_conversion() {
        use arrow_flight::error::FlightError;

        let auth = GrpcStatus::from_flight_error(FlightError::Tonic(Box::new(
            tonic::Status::permission_denied("denied"),
        )));
        assert!(ZerobusError::CreateStreamError(auth).is_auth_rejection());

        let non_auth = GrpcStatus::from_flight_error(FlightError::Tonic(Box::new(
            tonic::Status::unavailable("blip"),
        )));
        assert!(!ZerobusError::CreateStreamError(non_auth).is_auth_rejection());
    }

    /// Pins the invariant the whole `InvalidSchema` feature rests on: the
    /// server's `ErrorInfo` detail survives the `FlightError::Tonic -> tonic::Status`
    /// conversion. Production never sees the raw `Status` — the Arrow setup and
    /// reconnect paths (`stream/arrow/connection.rs`) call
    /// `from_setup_status(flight_error.into())`, so the details must round-trip through
    /// this `From` for schema-mismatch
    /// classification to work at all. Building a `Status` directly (as the other
    /// tests do) would skip this conversion and mask a regression here.
    #[cfg(feature = "arrow-flight")]
    #[test]
    fn schema_error_info_survives_flight_error_conversion() {
        use arrow_flight::error::FlightError;

        let status = schema_validation_status("FIELD_NOT_IN_TABLE,TYPE_INCOMPATIBLE");
        // Mirror the production path: server error arrives as a FlightError and
        // is converted to a Status before from_setup_status classifies it.
        let converted: tonic::Status = FlightError::Tonic(Box::new(status)).into();
        match ZerobusError::from_setup_status(converted) {
            ZerobusError::InvalidSchema { causes, .. } => {
                assert_eq!(
                    causes,
                    vec![
                        SchemaValidationCause::FieldNotInTable,
                        SchemaValidationCause::TypeIncompatible,
                    ]
                );
            }
            other => panic!("expected InvalidSchema after FlightError conversion, got {other:?}"),
        }
    }

    /// Build an InvalidArgument status carrying the server's schema-validation
    /// ErrorInfo, mirroring what Shinkansen sends on a schema mismatch.
    #[cfg(feature = "arrow-flight")]
    fn schema_validation_status(causes: &str) -> tonic::Status {
        use std::collections::HashMap;
        use tonic_types::ErrorDetails;

        let mut metadata = HashMap::new();
        metadata.insert("error_code".to_string(), "8001".to_string());
        metadata.insert("causes".to_string(), causes.to_string());
        tonic::Status::with_error_details(
            tonic::Code::InvalidArgument,
            "Arrow Flight schema validation failed: ...",
            ErrorDetails::with_error_info(
                "SCHEMA_VALIDATION_FAILED",
                "zerobus.databricks.com",
                metadata,
            ),
        )
    }

    #[cfg(feature = "arrow-flight")]
    #[test]
    fn setup_status_with_schema_error_info_classifies_as_invalid_schema() {
        let status = schema_validation_status("FIELD_NOT_IN_TABLE,TYPE_INCOMPATIBLE");
        let err = ZerobusError::from_setup_status(status);
        match err {
            ZerobusError::InvalidSchema {
                causes, error_code, ..
            } => {
                assert_eq!(
                    causes,
                    vec![
                        SchemaValidationCause::FieldNotInTable,
                        SchemaValidationCause::TypeIncompatible,
                    ]
                );
                // The server's numeric code is carried for telemetry.
                assert_eq!(error_code.as_deref(), Some("8001"));
            }
            other => panic!("expected InvalidSchema, got {other:?}"),
        }
    }

    /// A cause token this SDK version does not recognize is surfaced as
    /// `Unknown` rather than dropped, so newer server causes still reach callers.
    #[cfg(feature = "arrow-flight")]
    #[test]
    fn setup_status_maps_unknown_cause_token() {
        let status = schema_validation_status("FIELD_NOT_IN_TABLE,BRAND_NEW_CAUSE");
        match ZerobusError::from_setup_status(status) {
            ZerobusError::InvalidSchema { causes, .. } => {
                assert_eq!(
                    causes,
                    vec![
                        SchemaValidationCause::FieldNotInTable,
                        SchemaValidationCause::Unknown("BRAND_NEW_CAUSE".to_string()),
                    ]
                );
            }
            other => panic!("expected InvalidSchema, got {other:?}"),
        }
    }

    #[cfg(feature = "arrow-flight")]
    #[test]
    fn invalid_schema_is_not_retryable() {
        let err = ZerobusError::from_setup_status(schema_validation_status("FIELD_NOT_IN_TABLE"));
        assert!(!err.is_retryable());
    }

    #[cfg(feature = "arrow-flight")]
    #[test]
    fn setup_status_without_error_info_falls_back_to_create_stream_error() {
        // A plain InvalidArgument with no schema ErrorInfo stays a CreateStreamError.
        let status = tonic::Status::invalid_argument("some other bad argument");
        let err = ZerobusError::from_setup_status(status);
        assert!(matches!(err, ZerobusError::CreateStreamError(_)));
    }

    /// A status carrying the schema reason but a *different* domain is not a
    /// Zerobus schema mismatch and must stay a `CreateStreamError`, so an
    /// unrelated service reusing the reason token can't be misclassified.
    #[cfg(feature = "arrow-flight")]
    #[test]
    fn setup_status_with_wrong_domain_falls_back_to_create_stream_error() {
        use std::collections::HashMap;
        use tonic_types::ErrorDetails;

        let mut metadata = HashMap::new();
        metadata.insert("causes".to_string(), "FIELD_NOT_IN_TABLE".to_string());
        let status = tonic::Status::with_error_details(
            tonic::Code::InvalidArgument,
            "schema mismatch from some other service",
            ErrorDetails::with_error_info(
                "SCHEMA_VALIDATION_FAILED",
                "someone.else.example.com",
                metadata,
            ),
        );
        let err = ZerobusError::from_setup_status(status);
        assert!(matches!(err, ZerobusError::CreateStreamError(_)));
    }

    #[cfg(feature = "arrow-flight")]
    #[test]
    fn setup_status_preserves_grpc_code_on_fallback() {
        // Non-schema setup failures keep their original code for retry/auth
        // classification (e.g. Unauthenticated remains an auth rejection).
        let err = ZerobusError::from_setup_status(tonic::Status::unauthenticated("denied"));
        assert!(err.is_auth_rejection());
    }

    /// Absent metadata keys yield empty lists rather than panicking.
    #[cfg(feature = "arrow-flight")]
    #[test]
    fn invalid_schema_tolerates_missing_metadata() {
        use tonic_types::ErrorDetails;

        let status = tonic::Status::with_error_details(
            tonic::Code::InvalidArgument,
            "schema mismatch",
            ErrorDetails::with_error_info(
                "SCHEMA_VALIDATION_FAILED",
                "zerobus.databricks.com",
                std::collections::HashMap::new(),
            ),
        );
        match ZerobusError::from_setup_status(status) {
            ZerobusError::InvalidSchema {
                causes, error_code, ..
            } => {
                assert!(causes.is_empty());
                assert!(error_code.is_none());
            }
            other => panic!("expected InvalidSchema, got {other:?}"),
        }
    }

    #[test]
    fn server_retry_delay_returns_token_hint() {
        let err = ZerobusError::TokenTemporarilyUnavailable {
            status: 429,
            retry_after: Some(Duration::from_secs(45)),
        };
        assert_eq!(err.server_retry_delay(), Some(Duration::from_secs(45)));

        // A missing hint yields None, so the normal backoff applies.
        let err = ZerobusError::TokenTemporarilyUnavailable {
            status: 408,
            retry_after: None,
        };
        assert_eq!(err.server_retry_delay(), None);
    }

    #[test]
    fn token_temporarily_unavailable_display_is_pinned() {
        let err = ZerobusError::TokenTemporarilyUnavailable {
            status: 429,
            retry_after: Some(Duration::from_secs(5)),
        };
        assert_eq!(
            err.to_string(),
            "Token endpoint returned 429 Too Many Requests; retry after 5 s"
        );

        let err = ZerobusError::TokenTemporarilyUnavailable {
            status: 408,
            retry_after: None,
        };
        assert_eq!(
            err.to_string(),
            "Token endpoint returned 408 Request Timeout; retry later"
        );
    }
}
