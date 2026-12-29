//! Builder state shared by every client kind that targets one table.
//!
//! [`StreamBuilder`](super::StreamBuilder) and
//! [`UnaryClientBuilder`](super::UnaryClientBuilder) each wrap a
//! [`ClientBuilderCore`], and their public setters write the core's fields. The
//! core holds the SDK, the table name, the authentication choice, the record
//! format, recovery on or off, the retry count and backoff, the server
//! acknowledgement timeout, and the payload limit, which Arrow Flight streams
//! ignore. Each wrapper decides which formats it exposes and how it reports a
//! missing one. Settings that only streams have (in-flight limits, flush and
//! recovery-attempt timeouts, callbacks) stay in the stream builder.
//!
//! Authentication is private: set it through the `set_*` auth methods.
//! `resolve_headers_provider()` turns it into a headers provider.

use std::sync::Arc;
use std::time::Duration;

#[cfg(feature = "testing")]
use crate::headers_provider::NoAuthHeadersProvider;
#[cfg(feature = "pat-auth")]
use crate::headers_provider::PatHeadersProvider;
use crate::headers_provider::{
    FederatedTokenProvider, HeadersProvider, IdpTokenSupplier, OAuthHeadersProvider,
};
#[cfg(feature = "arrow-flight")]
use crate::stream::ArrowSchema;
use crate::stream_options::defaults;
#[cfg(feature = "avro")]
use crate::AvroSchema;
use crate::{MessageDescriptor, RecordType, ZerobusError, ZerobusResult, ZerobusSdk};

/// Internal representation of the authentication configuration.
enum AuthConfig {
    OAuth {
        client_id: String,
        client_secret: String,
    },
    /// External-IdP federation via RFC 8693 token exchange. `client_id` is
    /// `Some` for workload identity federation and `None` for account-level
    /// federation. The shared token cache is partitioned by the identity the
    /// caller already holds — the service principal `client_id` for workload,
    /// or the `idp_token_supplier`'s own stable identity (not a reusable pointer)
    /// for account-level — so distinct identities never collide, without the
    /// caller passing a partition key.
    FederatedAuth {
        idp_token_supplier: IdpTokenSupplier,
        client_id: Option<String>,
    },
    HeadersProvider(Arc<dyn HeadersProvider>),
    #[cfg(feature = "pat-auth")]
    PersonalAccessToken {
        token: String,
    },
    #[cfg(feature = "testing")]
    NoAuth,
}

/// Which record format was selected.
pub(super) enum FormatConfig {
    Json,
    CompiledProto(Box<prost_types::DescriptorProto>),
    DynamicProto(MessageDescriptor),
    #[cfg(feature = "arrow-flight")]
    Arrow(Arc<ArrowSchema>),
    #[cfg(feature = "avro")]
    Avro(String),
}

/// A non-Arrow format resolved into the pieces a gRPC request needs.
pub(super) struct GrpcFormat {
    pub(super) record_type: RecordType,
    pub(super) descriptor_proto: Option<prost_types::DescriptorProto>,
    pub(super) message_descriptor: Option<MessageDescriptor>,
    #[cfg(feature = "avro")]
    pub(super) avro_schema: Option<Arc<AvroSchema>>,
}

impl FormatConfig {
    pub(super) fn into_grpc(self) -> ZerobusResult<GrpcFormat> {
        let (record_type, descriptor_proto, message_descriptor) = match self {
            Self::Json => (RecordType::Json, None, None),
            Self::CompiledProto(descriptor) => (RecordType::Proto, Some(*descriptor), None),
            Self::DynamicProto(descriptor) => (
                RecordType::Proto,
                Some(descriptor.descriptor_proto().clone()),
                Some(descriptor),
            ),
            #[cfg(feature = "arrow-flight")]
            Self::Arrow(_) => {
                return Err(ZerobusError::InvalidArgument(
                    "Arrow format requires .build_arrow() instead of .build()".into(),
                ));
            }
            #[cfg(feature = "avro")]
            Self::Avro(json) => {
                let parsed = apache_avro::Schema::parse_str(&json).map_err(|e| {
                    ZerobusError::AvroSchemaParseError(format!("Failed to parse Avro schema: {e}"))
                })?;
                return Ok(GrpcFormat {
                    record_type: RecordType::Avro,
                    descriptor_proto: None,
                    message_descriptor: None,
                    avro_schema: Some(Arc::new(AvroSchema::new(json, parsed))),
                });
            }
        };

        Ok(GrpcFormat {
            record_type,
            descriptor_proto,
            message_descriptor,
            #[cfg(feature = "avro")]
            avro_schema: None,
        })
    }
}

// Lists `.personal_access_token()` in the missing-auth error only when that setter exists.
#[cfg(feature = "pat-auth")]
const PAT_AUTH_HINT: &str = ".personal_access_token(), ";
#[cfg(not(feature = "pat-auth"))]
const PAT_AUTH_HINT: &str = "";

pub(super) fn missing_auth_error() -> String {
    #[cfg(feature = "testing")]
    {
        format!("authentication is required: call .oauth(), .federated_auth(), {PAT_AUTH_HINT}.headers_provider(), or .no_auth()")
    }
    #[cfg(not(feature = "testing"))]
    {
        format!("authentication is required: call .oauth(), .federated_auth(), {PAT_AUTH_HINT}or .headers_provider()")
    }
}

/// Builds the headers provider for one unary call.
pub(crate) type HeadersProviderFactory = Arc<dyn Fn() -> Arc<dyn HeadersProvider> + Send + Sync>;

/// Target, format, and retry settings shared by the client builders.
pub(super) struct ClientBuilderCore<'a> {
    pub(super) sdk: &'a ZerobusSdk,
    pub(super) table_name: String,
    auth: Option<AuthConfig>,
    pub(super) format: Option<FormatConfig>,
    pub(super) recovery: bool,
    pub(super) recovery_retries: u32,
    /// Retries of the first open only. `None` uses `recovery_retries` when
    /// `recovery` is on and means no retries when it is off. Streams only.
    pub(super) create_retries: Option<u32>,
    pub(super) recovery_backoff_ms: u64,
    pub(super) server_lack_of_ack_timeout_ms: u64,
    pub(super) max_ingest_payload_bytes: usize,
}

#[allow(clippy::result_large_err)]
impl<'a> ClientBuilderCore<'a> {
    pub(super) fn new(sdk: &'a ZerobusSdk) -> Self {
        Self {
            sdk,
            table_name: String::new(),
            auth: None,
            format: None,
            recovery: defaults::RECOVERY,
            recovery_retries: defaults::RECOVERY_RETRIES,
            create_retries: None,
            recovery_backoff_ms: defaults::RECOVERY_BACKOFF_MS,
            server_lack_of_ack_timeout_ms: defaults::SERVER_LACK_OF_ACK_TIMEOUT_MS,
            max_ingest_payload_bytes: defaults::MAX_INGEST_PAYLOAD_BYTES,
        }
    }

    pub(super) fn set_oauth(&mut self, client_id: String, client_secret: String) {
        self.auth = Some(AuthConfig::OAuth {
            client_id,
            client_secret,
        });
    }

    pub(super) fn set_federated_auth(
        &mut self,
        idp_token_supplier: IdpTokenSupplier,
        client_id: Option<String>,
    ) {
        self.auth = Some(AuthConfig::FederatedAuth {
            idp_token_supplier,
            client_id,
        });
    }

    pub(super) fn set_headers_provider(&mut self, provider: Arc<dyn HeadersProvider>) {
        self.auth = Some(AuthConfig::HeadersProvider(provider));
    }

    #[cfg(feature = "pat-auth")]
    pub(super) fn set_personal_access_token(&mut self, token: String) {
        self.auth = Some(AuthConfig::PersonalAccessToken { token });
    }

    #[cfg(feature = "testing")]
    pub(super) fn set_no_auth(&mut self) {
        self.auth = Some(AuthConfig::NoAuth);
    }

    /// Name of the configured auth kind, for `Debug` output.
    pub(super) fn auth_kind(&self) -> &'static str {
        match &self.auth {
            Some(AuthConfig::OAuth { .. }) => "OAuth",
            Some(AuthConfig::FederatedAuth { .. }) => "FederatedAuth",
            Some(AuthConfig::HeadersProvider(_)) => "HeadersProvider",
            #[cfg(feature = "pat-auth")]
            Some(AuthConfig::PersonalAccessToken { .. }) => "PersonalAccessToken",
            #[cfg(feature = "testing")]
            Some(AuthConfig::NoAuth) => "NoAuth",
            None => "None",
        }
    }

    /// Name of the configured format, for `Debug` output.
    pub(super) fn format_kind(&self) -> &'static str {
        match &self.format {
            Some(FormatConfig::Json) => "Json",
            Some(FormatConfig::CompiledProto(_)) => "CompiledProto",
            Some(FormatConfig::DynamicProto(_)) => "DynamicProto",
            #[cfg(feature = "arrow-flight")]
            Some(FormatConfig::Arrow(_)) => "Arrow",
            #[cfg(feature = "avro")]
            Some(FormatConfig::Avro(_)) => "Avro",
            None => "None",
        }
    }

    /// Rejects a zero ack timeout, and a zero payload limit when the client
    /// enforces one (`checks_payload`).
    pub(super) fn validate_limits(&self, checks_payload: bool) -> ZerobusResult<()> {
        crate::stream_options::check_greater_than_zero(
            "server_lack_of_ack_timeout_ms",
            self.server_lack_of_ack_timeout_ms,
        )?;
        if checks_payload {
            crate::stream_options::check_greater_than_zero(
                "max_ingest_payload_bytes",
                self.max_ingest_payload_bytes as u64,
            )?;
        }
        Ok(())
    }

    /// Checks that the table name and authentication are set, in that order.
    pub(super) fn validate_target(&self) -> ZerobusResult<()> {
        if self.table_name.is_empty() {
            return Err(ZerobusError::InvalidArgument(
                "table name is required: call .table()".into(),
            ));
        }
        if self.auth.is_none() {
            return Err(ZerobusError::InvalidArgument(missing_auth_error()));
        }
        #[cfg(feature = "pat-auth")]
        if let Some(AuthConfig::PersonalAccessToken { token }) = &self.auth {
            // Whitespace alone can never authenticate, so it fails here like an
            // empty token. Only this check trims: the token is sent as given.
            if token.trim().is_empty() {
                return Err(ZerobusError::InvalidArgument(
                    "personal access token must not be empty".into(),
                ));
            }
        }
        Ok(())
    }

    /// Rejects a personal access token for an Arrow Flight stream, before any
    /// connection is opened, because the Arrow Flight endpoint does not accept one.
    #[cfg(all(feature = "arrow-flight", feature = "pat-auth"))]
    pub(super) fn reject_pat_for_arrow(&self) -> ZerobusResult<()> {
        if matches!(self.auth, Some(AuthConfig::PersonalAccessToken { .. })) {
            return Err(ZerobusError::InvalidArgument(
                "personal access token authentication is not supported for Arrow Flight streams: use .oauth(), .federated_auth(), or .headers_provider()"
                    .into(),
            ));
        }
        Ok(())
    }

    /// Resolve the headers provider from the stored auth config. For OAuth and
    /// federation, a proactive token refresh is bounded by `refresh_timeout`.
    pub(super) fn resolve_headers_provider(
        &self,
        refresh_timeout: Duration,
    ) -> ZerobusResult<Arc<dyn HeadersProvider>> {
        Ok(self.headers_provider_factory(refresh_timeout)?())
    }

    /// Like [`resolve_headers_provider`](Self::resolve_headers_provider), but
    /// returns a factory that a unary client calls once per call. OAuth and
    /// federation get a new provider each time, sharing the SDK's token cache,
    /// so a call invalidates only the token it was served. Other providers are
    /// shared by every call.
    pub(super) fn headers_provider_factory(
        &self,
        refresh_timeout: Duration,
    ) -> ZerobusResult<HeadersProviderFactory> {
        let table_name = self.table_name.clone();
        let workspace_id = self.sdk.workspace_id.clone();
        let unity_catalog_url = self.sdk.unity_catalog_url.clone();
        let token_cache = Arc::clone(&self.sdk.token_cache);
        let shared = |provider: Arc<dyn HeadersProvider>| -> HeadersProviderFactory {
            Arc::new(move || Arc::clone(&provider))
        };
        match self.auth.as_ref() {
            Some(AuthConfig::OAuth {
                client_id,
                client_secret,
            }) => {
                let (client_id, client_secret) = (client_id.clone(), client_secret.clone());
                Ok(Arc::new(move || {
                    Arc::new(OAuthHeadersProvider::with_cache(
                        client_id.clone(),
                        client_secret.clone(),
                        table_name.clone(),
                        workspace_id.clone(),
                        unity_catalog_url.clone(),
                        Arc::clone(&token_cache),
                        Some(refresh_timeout),
                    ))
                }))
            }
            Some(AuthConfig::FederatedAuth {
                idp_token_supplier,
                client_id,
            }) => {
                let (idp_token_supplier, client_id) =
                    (idp_token_supplier.clone(), client_id.clone());
                // Federation mirrors OAuth's proactive-refresh bound so a stalled
                // token exchange falls back to the cached token before the setup
                // deadline, keeping client-credentials and token-exchange at parity.
                Ok(Arc::new(move || {
                    Arc::new(FederatedTokenProvider::with_cache(
                        client_id.clone(),
                        idp_token_supplier.clone(),
                        table_name.clone(),
                        workspace_id.clone(),
                        unity_catalog_url.clone(),
                        Arc::clone(&token_cache),
                        Some(refresh_timeout),
                    ))
                }))
            }
            Some(AuthConfig::HeadersProvider(p)) => Ok(shared(Arc::clone(p))),
            #[cfg(feature = "pat-auth")]
            Some(AuthConfig::PersonalAccessToken { token }) => Ok(shared(Arc::new(
                PatHeadersProvider::new(token.clone(), table_name),
            ))),
            #[cfg(feature = "testing")]
            Some(AuthConfig::NoAuth) => Ok(shared(Arc::new(NoAuthHeadersProvider))),
            None => Err(ZerobusError::InvalidArgument(missing_auth_error())),
        }
    }
}
