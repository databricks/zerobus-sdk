use std::time::{Duration, SystemTime, UNIX_EPOCH};

use base64::engine::general_purpose::{URL_SAFE, URL_SAFE_NO_PAD};
use base64::Engine as _;
use tokio::time::Instant;
use tracing::{debug, info, warn};

use crate::schema::{request_workspace_token, SchemaFetchOptions};
use crate::{ZerobusError, ZerobusResult};

/// An access token together with its time-to-live as reported by the OAuth
/// server, if any.
pub(crate) struct FetchedToken {
    /// The OAuth 2.0 access token.
    pub(crate) token: String,
    /// Lifetime of the token derived from the `expires_in` field of the OAuth
    /// response. `None` if the server did not return a usable `expires_in`, in
    /// which case the token must not be cached.
    pub(crate) expires_in: Option<Duration>,
}

/// Why a token mint was triggered. Logged on the mint so operators can tell a
/// cold start from a proactive refresh from caching being off.
#[derive(Clone, Copy, Debug)]
pub(crate) enum MintReason {
    /// No usable cached token (cold start or the cached token had expired).
    ColdMiss,
    /// A cached token entered the refresh window and was proactively renewed.
    Refresh,
    /// Token caching is disabled, so every stream creation mints.
    CacheDisabled,
    /// Minted outside the cache via the public `get_token` /
    /// `get_token_with_expiry`.
    Direct,
}

impl MintReason {
    fn as_str(self) -> &'static str {
        match self {
            MintReason::ColdMiss => "cold_miss",
            MintReason::Refresh => "refresh",
            MintReason::CacheDisabled => "cache_disabled",
            MintReason::Direct => "direct",
        }
    }
}

/// Bounds `get_token`; stream creation is bounded by its recovery timeout.
const DIRECT_TOKEN_TIMEOUT: Duration = Duration::from_secs(30);

/// Largest wait the SDK honors from a token endpoint `Retry-After` header
/// (on an HTTP 408 or 429). A larger value is clamped to this cap, not
/// dropped, so a server asking for hours still limits one retry to at most
/// 2 minutes (unless `recovery_backoff_ms` is above 60 s). The backoff
/// waits `max(base, hint)` plus random jitter of up to that floor
/// (`backoff::retry_delay`), so a capped hint makes one retry wait 60–120 s
/// with the default 2 s `recovery_backoff_ms`.
const MAX_TOKEN_RETRY_AFTER: Duration = Duration::from_secs(60);

/// Returned by [`DefaultTokenFactory::get_token_with_expiry`]. `Debug` redacts
/// the token.
#[derive(Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct OAuthToken {
    pub access_token: String,
    /// `None` if the server reported no lifetime. Measured from when the
    /// request was sent.
    pub expires_at: Option<SystemTime>,
}

impl std::fmt::Debug for OAuthToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OAuthToken")
            .field("access_token", &"<redacted>")
            .field("expires_at", &self.expires_at)
            .finish()
    }
}

/// Default OAuth 2.0 token factory for Unity Catalog authentication.
///
/// This factory implements the OAuth 2.0 client credentials flow with Unity Catalog
/// authorization details to obtain access tokens for Zerobus API access.
pub struct DefaultTokenFactory {}

impl DefaultTokenFactory {
    /// Obtains an OAuth 2.0 access token for Zerobus API access.
    ///
    /// # Arguments
    ///
    /// * `uc_endpoint` - Unity Catalog endpoint URL
    /// * `table_name` - Full table name in format "catalog.schema.table"
    /// * `client_id` - OAuth client ID
    /// * `client_secret` - OAuth client secret
    /// * `workspace_id` - Databricks workspace ID
    ///
    /// # Returns
    ///
    /// Returns an access token string on success, or a `ZerobusError` on failure.
    ///
    /// # Errors
    ///
    /// * `InvalidTableName` - If the table name is not "catalog.schema.table"
    /// * `InvalidUCTokenError` - If the token request is rejected or returns invalid data
    /// * `TokenFetchError` - If the token endpoint is unreachable or drops the
    ///   connection, returns a 5xx, or doesn't respond within 30 seconds (retryable)
    /// * `TokenTemporarilyUnavailable` - If the token endpoint returns 408 or
    ///   429 (retryable; carries the `Retry-After` hint when usable,
    ///   capped at 60 s)
    ///
    /// This function performs one attempt: it never retries, but the
    /// `TokenFetchError` and `TokenTemporarilyUnavailable` failures report
    /// [`retryable`](ZerobusError::is_retryable) so a caller can retry.
    pub async fn get_token(
        uc_endpoint: &str,
        table_name: &str,
        client_id: &str,
        client_secret: &str,
        workspace_id: &str,
    ) -> ZerobusResult<String> {
        let fetch = Self::fetch_token(
            uc_endpoint,
            table_name,
            client_id,
            client_secret,
            workspace_id,
            MintReason::Direct,
        );
        let fetched = tokio::time::timeout(DIRECT_TOKEN_TIMEOUT, fetch)
            .await
            .map_err(|_| {
                ZerobusError::TokenFetchError(format!(
                    "Token request timed out after {}s",
                    DIRECT_TOKEN_TIMEOUT.as_secs()
                ))
            })??;
        Ok(fetched.token)
    }

    /// Mints the table-scoped OAuth token the SDK uses for its streams and
    /// returns it with its expiry. Use it to authenticate clients of Zerobus'
    /// other API protocols, e.g. Kafka's SASL/OAUTHBEARER. Every call mints a
    /// new token.
    ///
    /// Unlike [`get_token`](Self::get_token), `workspace_url` must use `https`
    /// (`http` is accepted only for a loopback IP address, for local testing),
    /// the request doesn't follow redirects, and `options.timeout` bounds it.
    ///
    /// # Arguments
    ///
    /// * `workspace_url` - Databricks workspace URL
    /// * `table_name` - Full table name in format "catalog.schema.table"
    /// * `client_id` - OAuth client ID
    /// * `client_secret` - OAuth client secret
    /// * `workspace_id` - Databricks workspace ID
    /// * `options` - Request options; `SchemaFetchOptions::default()` gives a
    ///   30-second timeout
    ///
    /// # Errors
    ///
    /// Invalid input fails before anything is sent: `InvalidTableName` unless
    /// the table name is "catalog.schema.table", `InvalidUCEndpointError` for a
    /// malformed or non-`https` `workspace_url`, and `InvalidArgument` for a zero
    /// timeout. Otherwise:
    ///
    /// * `InvalidUCTokenError` - If the token request is rejected or returns invalid data
    /// * `TokenFetchError` - If the token endpoint is unreachable or drops the
    ///   connection, returns a 5xx, or doesn't respond within `options.timeout` (retryable)
    /// * `TokenTemporarilyUnavailable` - If the token endpoint returns 408 or
    ///   429 (retryable; carries the `Retry-After` hint when usable,
    ///   capped at 60 s)
    ///
    /// Like [`get_token`](Self::get_token), this function performs one attempt:
    /// it never retries, but the `TokenFetchError` and
    /// `TokenTemporarilyUnavailable` failures report
    /// [`retryable`](ZerobusError::is_retryable) so a caller can retry.
    pub async fn get_token_with_expiry(
        workspace_url: &str,
        table_name: &str,
        client_id: &str,
        client_secret: &str,
        workspace_id: &str,
        options: &SchemaFetchOptions,
    ) -> ZerobusResult<OAuthToken> {
        debug!(table = %table_name, "requesting Zerobus token (client_credentials)");
        let requested_at = SystemTime::now();
        let started = Instant::now();
        let result = async {
            let params = Self::client_credentials_form_params(table_name, workspace_id)?;
            request_workspace_token(workspace_url, &params, client_id, client_secret, options).await
        }
        .await;
        Self::log_mint_outcome(
            table_name,
            MintReason::Direct,
            started.elapsed().as_millis() as u64,
            &result,
            "client_credentials",
        );
        let fetched = result?;
        Ok(OAuthToken {
            access_token: fetched.token,
            expires_at: fetched
                .expires_in
                .and_then(|ttl| requested_at.checked_add(ttl)),
        })
    }

    /// Obtains an OAuth 2.0 access token along with its reported lifetime.
    ///
    /// This is the caching-aware variant of [`get_token`](Self::get_token): in
    /// addition to the token it returns the `expires_in` value from the OAuth
    /// response so callers can cache the token until it nears expiry. Uses the
    /// client-credentials grant (client_id + secret).
    pub(crate) async fn fetch_token(
        uc_endpoint: &str,
        table_name: &str,
        client_id: &str,
        client_secret: &str,
        workspace_id: &str,
        reason: MintReason,
    ) -> ZerobusResult<FetchedToken> {
        debug!(table = %table_name, "requesting Zerobus token (client_credentials)");
        let started = Instant::now();
        let result = Self::fetch_token_inner(
            uc_endpoint,
            table_name,
            client_id,
            client_secret,
            workspace_id,
        )
        .await;
        Self::log_mint_outcome(
            table_name,
            reason,
            started.elapsed().as_millis() as u64,
            &result,
            "client_credentials",
        );
        result
    }

    /// Obtains a Databricks access token by exchanging an external IdP token
    /// (e.g. an Entra ID JWT) for a Zerobus-scoped Databricks token via the
    /// RFC 8693 token-exchange grant.
    ///
    /// Used by [`FederatedTokenProvider`](crate::FederatedTokenProvider). The
    /// request is shaped identically to the client-credentials grant (same
    /// Zerobus resource, scope, and table-scoped authorization details); only
    /// the grant-specific parameters differ: `grant_type=token-exchange`, the
    /// `subject_token` carrying the IdP JWT, and — for workload identity
    /// federation — the Databricks service principal `client_id`. `client_id`
    /// is `None` for account-level federation (identity resolved via SCIM).
    pub(crate) async fn fetch_exchanged_token(
        uc_endpoint: &str,
        table_name: &str,
        client_id: Option<&str>,
        subject_token: &str,
        workspace_id: &str,
        reason: MintReason,
    ) -> ZerobusResult<FetchedToken> {
        debug!(table = %table_name, "requesting Zerobus token (token-exchange)");
        let started = Instant::now();
        let result = Self::fetch_exchanged_token_inner(
            uc_endpoint,
            table_name,
            client_id,
            subject_token,
            workspace_id,
        )
        .await;
        Self::log_mint_outcome(
            table_name,
            reason,
            started.elapsed().as_millis() as u64,
            &result,
            "token_exchange",
        );
        result
    }

    /// Emits the structured mint log shared by every grant type. `grant`
    /// distinguishes the client-credentials path from the token-exchange path.
    fn log_mint_outcome(
        table_name: &str,
        reason: MintReason,
        elapsed_ms: u64,
        result: &ZerobusResult<FetchedToken>,
        grant: &'static str,
    ) {
        match result {
            Ok(FetchedToken {
                expires_in: Some(ttl),
                ..
            }) => info!(
                table = %table_name,
                reason = reason.as_str(),
                grant,
                expires_in_secs = ttl.as_secs(),
                elapsed_ms,
                "minted Zerobus token"
            ),
            Ok(FetchedToken {
                expires_in: None, ..
            }) => warn!(
                table = %table_name,
                reason = reason.as_str(),
                grant,
                elapsed_ms,
                "minted Zerobus token but UC returned no expires_in; token will not be cached"
            ),
            Err(err) => warn!(
                table = %table_name,
                reason = reason.as_str(),
                grant,
                retryable = err.is_retryable(),
                elapsed_ms,
                "failed to mint Zerobus token: {err}"
            ),
        }
    }

    /// Client-credentials grant: builds the shared Zerobus-scoped request and
    /// adds `grant_type=client_credentials`, authenticating with HTTP Basic
    /// (client_id + secret).
    async fn fetch_token_inner(
        uc_endpoint: &str,
        table_name: &str,
        client_id: &str,
        client_secret: &str,
        workspace_id: &str,
    ) -> ZerobusResult<FetchedToken> {
        let params = Self::client_credentials_form_params(table_name, workspace_id)?;
        Self::post_token_request(uc_endpoint, &params, Some((client_id, client_secret))).await
    }

    /// Builds the full client-credentials form parameters: the shared
    /// Zerobus-scoped parameters plus `grant_type=client_credentials`.
    #[allow(clippy::result_large_err)]
    fn client_credentials_form_params(
        table_name: &str,
        workspace_id: &str,
    ) -> ZerobusResult<Vec<(&'static str, String)>> {
        let mut params = Self::zerobus_scoped_form_params(table_name, workspace_id)?;
        params.push(("grant_type", "client_credentials".to_string()));
        Ok(params)
    }

    /// Token-exchange grant (RFC 8693): builds the shared Zerobus-scoped request
    /// with the exchange-specific parameters and posts it. No HTTP Basic auth —
    /// the subject token is the credential.
    async fn fetch_exchanged_token_inner(
        uc_endpoint: &str,
        table_name: &str,
        client_id: Option<&str>,
        subject_token: &str,
        workspace_id: &str,
    ) -> ZerobusResult<FetchedToken> {
        let params =
            Self::exchange_form_params(table_name, client_id, subject_token, workspace_id)?;
        let mut fetched = Self::post_token_request(uc_endpoint, &params, None).await?;
        // The exchanged token inherits the subject JWT's expiry, but UC's
        // `expires_in` may report a longer lifetime than the subject has left.
        // Cap the cached TTL at the subject's remaining life so the token is
        // never served past the point its subject expired.
        fetched.expires_in = Self::cap_ttl_to_subject_jwt(fetched.expires_in, subject_token);
        Ok(fetched)
    }

    /// Best-effort upper bound on the exchanged token's cache TTL, capping it at
    /// the subject JWT's remaining lifetime. If the subject is not a decodable
    /// JWT with a numeric `exp`, or `expires_in` is absent, the original
    /// `expires_in` is returned unchanged — the server already validated the
    /// exchange, so falling back never serves a worse token than before. A
    /// decodable-but-already-expired subject caps the TTL to zero, so the cache
    /// treats the token as dead on arrival (a retryable re-mint) rather than
    /// serving it past the subject's expiry.
    fn cap_ttl_to_subject_jwt(
        expires_in: Option<Duration>,
        subject_token: &str,
    ) -> Option<Duration> {
        let expires_in = expires_in?;
        match Self::jwt_exp_remaining(subject_token) {
            Some(remaining) => Some(expires_in.min(remaining)),
            None => Some(expires_in),
        }
    }

    /// Remaining lifetime from a JWT's **unverified** `exp` claim: `Some(exp -
    /// now)` for a future `exp`, `Some(Duration::ZERO)` when `exp` is already
    /// past (or clock-skewed), and `None` only when the token is not a readable
    /// JWT with a numeric `exp`. The signature is deliberately NOT verified:
    /// `exp` is used only to shorten our own cache TTL, never to authorize — the
    /// server validates the subject token during the exchange. `exp` is an RFC
    /// 7519 NumericDate (seconds since the Unix epoch).
    fn jwt_exp_remaining(token: &str) -> Option<Duration> {
        // A JWT is `header.payload.signature`; the payload (second segment) is
        // base64url-encoded JSON. The spec uses unpadded base64url, but some
        // issuers emit padded (`=`) payloads, so accept both rather than silently
        // failing to decode (which would drop the cap and keep UC's `expires_in`).
        let payload_b64 = token.split('.').nth(1)?;
        let payload = URL_SAFE_NO_PAD
            .decode(payload_b64)
            .or_else(|_| URL_SAFE.decode(payload_b64))
            .ok()?;
        let claims: serde_json::Value = serde_json::from_slice(&payload).ok()?;
        // `exp` is an RFC 7519 NumericDate: usually an integer, but the spec allows
        // a non-integer (float) value, which `as_u64` would miss. Accept an integer
        // directly, else a finite float truncated to whole seconds (sub-second
        // precision is irrelevant for a token TTL). A finite non-positive value is a
        // readable already-expired subject, so clamp it to 0 (which yields a ZERO
        // remaining lifetime below) rather than dropping the cap and keeping UC's
        // `expires_in`.
        let exp_claim = claims.get("exp")?;
        let exp_secs = exp_claim.as_u64().or_else(|| {
            let secs = exp_claim.as_f64()?;
            if !secs.is_finite() {
                return None;
            }
            Some(if secs <= 0.0 { 0 } else { secs as u64 })
        })?;
        let exp = Duration::from_secs(exp_secs);
        let now = SystemTime::now().duration_since(UNIX_EPOCH).ok()?;
        // A readable-but-already-expired subject yields `ZERO`, not `None`, so the
        // TTL cap becomes zero and the cache treats the exchanged token as dead on
        // arrival (a retryable re-mint) rather than caching a token past its
        // subject's expiry. `None` is reserved for a genuinely undecodable subject,
        // where we can only fall back to `expires_in`.
        exp.checked_sub(now).or(Some(Duration::ZERO))
    }

    /// Builds the full RFC 8693 token-exchange form parameters: the shared
    /// Zerobus-scoped parameters plus the exchange-specific ones, including
    /// `client_id` only for workload identity federation.
    #[allow(clippy::result_large_err)]
    fn exchange_form_params(
        table_name: &str,
        client_id: Option<&str>,
        subject_token: &str,
        workspace_id: &str,
    ) -> ZerobusResult<Vec<(&'static str, String)>> {
        let mut params = Self::zerobus_scoped_form_params(table_name, workspace_id)?;
        params.push((
            "grant_type",
            "urn:ietf:params:oauth:grant-type:token-exchange".to_string(),
        ));
        params.push(("subject_token", subject_token.to_string()));
        params.push((
            "subject_token_type",
            "urn:ietf:params:oauth:token-type:jwt".to_string(),
        ));
        // Present for workload identity federation, naming the Databricks
        // service principal; omitted for account-level federation, where the
        // subject is resolved to a SCIM-synced identity.
        if let Some(client_id) = client_id {
            params.push(("client_id", client_id.to_string()));
        }
        Ok(params)
    }

    /// Builds the Zerobus-scoped OAuth form parameters shared by every grant
    /// type: `scope=all-apis`, the `zerobusDirectWriteApi` resource for this
    /// workspace, and the table-scoped Unity Catalog `authorization_details`.
    /// Both the client-credentials grant and the RFC 8693 token-exchange grant
    /// send an identical Zerobus-scoped request; only the grant-specific
    /// parameters (grant_type, credentials/subject_token) differ. Keeping this
    /// in one place keeps the two grants at parity.
    #[allow(clippy::result_large_err)]
    fn zerobus_scoped_form_params(
        table_name: &str,
        workspace_id: &str,
    ) -> ZerobusResult<Vec<(&'static str, String)>> {
        let authorization_details = Self::table_authorization_details(
            table_name,
            &["SELECT", "MODIFY"],
            Some("zerobuswrite"),
        )?;

        Ok(vec![
            ("scope", "all-apis".to_string()),
            (
                "resource",
                format!(
                    "api://databricks/workspaces/{}/zerobusDirectWriteApi",
                    workspace_id
                ),
            ),
            ("authorization_details", authorization_details),
        ])
    }

    /// Builds the client-credentials form parameters for a token that can only
    /// read `table_name` through the Unity Catalog REST API: `USE CATALOG`,
    /// `USE SCHEMA`, and `SELECT`, with no Zerobus resource or operation.
    #[allow(clippy::result_large_err)]
    pub(crate) fn table_read_form_params(
        table_name: &str,
    ) -> ZerobusResult<Vec<(&'static str, String)>> {
        Ok(vec![
            ("grant_type", "client_credentials".to_string()),
            ("scope", "all-apis".to_string()),
            (
                "authorization_details",
                Self::table_authorization_details(table_name, &["SELECT"], None)?,
            ),
        ])
    }

    /// Serializes the Unity Catalog `authorization_details` that downscope a
    /// token to one table: `USE CATALOG` and `USE SCHEMA` on its parents, plus
    /// `table_privileges` (restricted to `operation`, if given) on the table.
    #[allow(clippy::result_large_err)]
    fn table_authorization_details(
        table_name: &str,
        table_privileges: &[&str],
        operation: Option<&str>,
    ) -> ZerobusResult<String> {
        let (catalog, schema, table) = Self::parse_table_name(table_name)?;

        let mut table_entry = serde_json::json!({
            "type": "unity_catalog_privileges",
            "privileges": table_privileges,
            "object_type": "TABLE",
            "object_full_path": format!("{}.{}.{}", catalog, schema, table),
        });
        if let Some(operation) = operation {
            table_entry["operations"] = serde_json::json!([operation]);
        }

        Ok(serde_json::json!([
            {
                "type": "unity_catalog_privileges",
                "privileges": ["USE CATALOG"],
                "object_type": "CATALOG",
                "object_full_path": catalog
            },
            {
                "type": "unity_catalog_privileges",
                "privileges": ["USE SCHEMA"],
                "object_type": "SCHEMA",
                "object_full_path": format!("{}.{}", catalog, schema)
            },
            table_entry
        ])
        .to_string())
    }

    /// Posts a token request to the UC OIDC endpoint and parses the response.
    /// Shared by every grant: `basic_auth` carries the client-credentials
    /// Basic header when present, and is `None` for the token-exchange grant.
    async fn post_token_request(
        uc_endpoint: &str,
        params: &[(&str, String)],
        basic_auth: Option<(&str, &str)>,
    ) -> ZerobusResult<FetchedToken> {
        let token_endpoint = format!("{}/oidc/v1/token", uc_endpoint);
        Self::send_token_request(&reqwest::Client::new(), &token_endpoint, params, basic_auth).await
    }

    /// Posts `params` to the full `token_endpoint` URL with `client` and parses
    /// the token response.
    pub(crate) async fn send_token_request(
        client: &reqwest::Client,
        token_endpoint: &str,
        params: &[(&str, String)],
        basic_auth: Option<(&str, &str)>,
    ) -> ZerobusResult<FetchedToken> {
        let mut request = client.post(token_endpoint);
        if let Some((client_id, client_secret)) = basic_auth {
            request = request.basic_auth(client_id, Some(client_secret));
        }

        let resp = request
            .form(params)
            .send()
            .await
            .map_err(Self::handle_http_error)?;

        if !resp.status().is_success() {
            let status_code = resp.status().as_u16();
            // A 408/429 error doesn't use the body, so don't read it: a body
            // that stalls would wait for the outer timeout and lose the
            // Retry-After hint.
            if matches!(status_code, 408 | 429) {
                let retry_after = resp
                    .headers()
                    .get(reqwest::header::RETRY_AFTER)
                    .and_then(|v| v.to_str().ok())
                    .and_then(|v| Self::parse_retry_after(v, SystemTime::now()));
                return Err(ZerobusError::TokenTemporarilyUnavailable {
                    status: status_code,
                    retry_after,
                });
            }
            let body = read_error_body(resp).await;

            return Err(Self::classify_status_code(
                status_code,
                oauth_error_details(body.as_deref()),
            ));
        }

        // Read the body before parsing it, so a timeout or dropped connection
        // while reading stays retryable and only malformed JSON is permanent.
        let body = resp.bytes().await.map_err(|e| {
            if e.is_timeout() {
                Self::handle_http_error(e)
            } else {
                ZerobusError::TokenFetchError(format!(
                    "Failed to read token response: {}",
                    sanitize_error_field(&e.to_string())
                ))
            }
        })?;
        let body: serde_json::Value = serde_json::from_slice(&body).map_err(|e| {
            ZerobusError::InvalidUCTokenError(format!("Parse failed with error: {}", e))
        })?;

        let token = body["access_token"]
            .as_str()
            .ok_or_else(|| ZerobusError::InvalidUCTokenError("access_token missing".to_string()))?
            .to_string();

        // Reject a token that can't be a header value before it is returned, so
        // an unusable token never enters the cache and poisons it until expiry.
        if !Self::is_usable_as_header(&token) {
            return Err(ZerobusError::InvalidUCTokenError(
                "access token is not a valid HTTP header value".to_string(),
            ));
        }

        let expires_in = Self::parse_expires_in(&body);

        Ok(FetchedToken { token, expires_in })
    }

    /// Reports whether `token` can be sent as the `authorization` header value
    /// (`Bearer <token>`). The gRPC and Arrow paths both encode it this way, so a
    /// token that fails here is unusable and must not be cached.
    fn is_usable_as_header(token: &str) -> bool {
        tonic::metadata::AsciiMetadataValue::try_from(format!("Bearer {token}").as_str()).is_ok()
    }

    /// Parses the OAuth `expires_in` field (token lifetime in seconds) into a
    /// `Duration`. A plain JSON integer (`3600`) and a quoted one (`"3600"`) are
    /// both accepted.
    ///
    /// `expires_in` is optional in the OAuth spec; a missing value, or one that
    /// is not a positive integer, yields `None`.
    fn parse_expires_in(body: &serde_json::Value) -> Option<Duration> {
        let secs = match &body["expires_in"] {
            serde_json::Value::Number(n) => n.as_u64(),
            serde_json::Value::String(s) => s.trim().parse::<u64>().ok(),
            _ => None,
        }?;

        if secs == 0 {
            return None;
        }

        Some(Duration::from_secs(secs))
    }

    /// Maps a status to its error: 408/429 give `TokenTemporarilyUnavailable`
    /// without a hint (these callers have no response headers), 5xx give
    /// `TokenFetchError`, other statuses give `InvalidUCTokenError`.
    ///
    /// # Arguments
    ///
    /// * `status_code` - HTTP status code (e.g., 404, 500)
    /// * `message` - Sanitized error details, never a raw response body
    fn classify_status_code(status_code: u16, message: String) -> ZerobusError {
        if status_code == 408 || status_code == 429 {
            ZerobusError::TokenTemporarilyUnavailable {
                status: status_code,
                retry_after: None,
            }
        } else if status_code >= 500 {
            ZerobusError::TokenFetchError(format!(
                "Unity catalog server error ({}): {}",
                status_code, message
            ))
        } else {
            ZerobusError::InvalidUCTokenError(format!(
                "Client error ({}): {}",
                status_code, message
            ))
        }
    }

    /// Parses a token endpoint `Retry-After` header value: either
    /// delta-seconds (`1*DIGIT`, surrounding whitespace trimmed) or an
    /// HTTP-date, measured from `now` (injected so tests need no clock). A
    /// date-based wait is rounded up to whole seconds, the header's precision,
    /// so it is never shorter than the server asked.
    ///
    /// Returns `None` — so the caller falls back to its normal backoff — when
    /// the value is empty, junk, signed (`+30` or `-1` is not `1*DIGIT`), a
    /// past date (already expired, meaning "retry now"), zero, or
    /// unrepresentable. A wait above [`MAX_TOKEN_RETRY_AFTER`] is clamped to
    /// the cap rather than dropped; this includes a digit string too large
    /// for `u64`.
    fn parse_retry_after(value: &str, now: SystemTime) -> Option<Duration> {
        let value = value.trim();
        if value.is_empty() {
            return None;
        }
        let delay = if value.bytes().all(|b| b.is_ascii_digit()) {
            // Only digits remain, so a parse failure is an overflow: a wait
            // far above the cap.
            value
                .parse::<u64>()
                .map_or(MAX_TOKEN_RETRY_AFTER, Duration::from_secs)
        } else {
            let date = httpdate::parse_http_date(value).ok()?;
            let delay = date.duration_since(now).ok()?;
            if delay.subsec_nanos() == 0 {
                delay
            } else {
                Duration::from_secs(delay.as_secs().saturating_add(1))
            }
        };
        // A zero wait (a `0` hint, or a date equal to `now`) sets no floor
        // beyond the caller's own backoff.
        Some(delay.min(MAX_TOKEN_RETRY_AFTER)).filter(|d| !d.is_zero())
    }

    /// Helper to classify HTTP errors as retryable (`TokenFetchError` or
    /// `TokenTemporarilyUnavailable`) or non-retryable.
    ///
    /// Retryable:
    /// - Network errors (timeout, connection failure, dropped connection)
    /// - Server errors (5xx status codes)
    /// - Token endpoint 408 and 429 (`TokenTemporarilyUnavailable`)
    ///
    /// Non-retryable:
    /// - Other client errors (other 4xx status codes - bad credentials, invalid request, etc.)
    /// - Builder errors (bad URL) and redirect loops, which retrying can't fix
    fn handle_http_error(error: reqwest::Error) -> ZerobusError {
        // reqwest's text names a URL, a redirect target included, so it is
        // capped and cleaned like the response fields.
        let detail = sanitize_error_field(&error.to_string());
        if error.is_timeout() {
            return ZerobusError::TokenFetchError(format!("Token request timed out: {detail}"));
        }
        if error.is_connect() {
            return ZerobusError::TokenFetchError(format!("Network error: {detail}"));
        }
        if let Some(status) = error.status() {
            // A reqwest send error carries a status but no response headers,
            // so a 408/429 here has no Retry-After hint.
            return Self::classify_status_code(status.as_u16(), detail);
        }
        if error.is_builder() || error.is_redirect() {
            return ZerobusError::InvalidUCTokenError(format!("Request failed: {detail}"));
        }
        // A dropped connection, a reset mid-exchange, or any other send
        // failure without a status: transient, so let the caller retry.
        ZerobusError::TokenFetchError(format!("Network error: {detail}"))
    }

    /// Parses a fully qualified table name into its components.
    ///
    /// # Arguments
    ///
    /// * `table_name` - Full table name in format "catalog.schema.table"
    ///
    /// # Returns
    ///
    /// Returns a tuple of (catalog, schema, table) on success.
    ///
    /// # Errors
    ///
    /// * `InvalidTableName` - If the table name doesn't have exactly 3 non-empty parts.
    #[allow(clippy::result_large_err)]
    pub(crate) fn parse_table_name(
        table_name: &str,
    ) -> Result<(String, String, String), ZerobusError> {
        let parts: Vec<&str> = table_name.split('.').collect();

        if parts.len() != 3 {
            return Err(ZerobusError::InvalidTableName(format!(
                "Table name must have exactly 3 parts (catalog.schema.table), found {} parts",
                parts.len()
            )));
        }

        let catalog = parts[0];
        let schema = parts[1];
        let table = parts[2];

        if catalog.is_empty() {
            return Err(ZerobusError::InvalidTableName(
                "Catalog name cannot be empty".to_string(),
            ));
        }
        if schema.is_empty() {
            return Err(ZerobusError::InvalidTableName(
                "Schema name cannot be empty".to_string(),
            ));
        }
        if table.is_empty() {
            return Err(ZerobusError::InvalidTableName(
                "Table name cannot be empty".to_string(),
            ));
        }

        Ok((catalog.to_string(), schema.to_string(), table.to_string()))
    }
}

/// Longest value of any one reported error field, in characters.
const MAX_OAUTH_ERROR_FIELD_CHARS: usize = 256;

/// Largest error response body that is read and parsed, in bytes.
const MAX_ERROR_BODY_BYTES: usize = 16 * 1024;

/// Reads an error response body, stopping at [`MAX_ERROR_BODY_BYTES`]. A larger
/// body comes back empty, which reports as omitted, and `None` means the read
/// failed.
async fn read_error_body(mut resp: reqwest::Response) -> Option<Vec<u8>> {
    let mut body = Vec::new();
    while let Some(chunk) = resp.chunk().await.ok()? {
        if body.len() + chunk.len() > MAX_ERROR_BODY_BYTES {
            return Some(Vec::new());
        }
        body.extend_from_slice(&chunk);
    }
    Some(body)
}

/// Summarizes a token endpoint error body as the OAuth `error` and
/// `error_description` fields, followed by the Databricks `error_code` and
/// `message` fields when present. Everything else in the body is dropped,
/// because the body is arbitrary server or gateway text and the error is
/// logged and surfaced to users. `None` means the body could not be read.
fn oauth_error_details(body: Option<&[u8]>) -> String {
    let Some(body) = body else {
        return "response body unreadable".to_string();
    };
    let parsed: Option<serde_json::Value> = serde_json::from_slice(body).ok();
    let parts: Vec<String> = ["error", "error_description", "error_code", "message"]
        .into_iter()
        .filter_map(|name| {
            let value = sanitize_error_field(parsed.as_ref()?.get(name)?.as_str()?);
            (!value.is_empty()).then(|| format!("{name}: {value}"))
        })
        .collect();

    if parts.is_empty() {
        "response body omitted".to_string()
    } else {
        parts.join(", ")
    }
}

/// Reports characters that render as nothing or reorder text: Unicode format
/// characters such as bidi controls, zero-width and joiner characters, the BOM
/// and tag characters.
fn is_invisible_format_char(c: char) -> bool {
    matches!(
        c,
        '\u{00AD}'
            | '\u{061C}'
            | '\u{180E}'
            | '\u{200B}'..='\u{200F}'
            | '\u{202A}'..='\u{202E}'
            | '\u{2060}'..='\u{2064}'
            | '\u{2066}'..='\u{206F}'
            | '\u{FEFF}'
            | '\u{FFF9}'..='\u{FFFB}'
            | '\u{E0000}'..='\u{E007F}'
    )
}

/// Flattens control, whitespace and invisible format characters into single
/// spaces and stops at the field cap, without allocating for the rest of the
/// input.
fn sanitize_error_field(value: &str) -> String {
    let mut out = String::new();
    let mut chars = 0;
    let mut pending_space = false;
    for c in value.chars() {
        if c.is_control() || c.is_whitespace() || is_invisible_format_char(c) {
            pending_space = !out.is_empty();
            continue;
        }
        let needed = 1 + usize::from(pending_space);
        if chars + needed > MAX_OAUTH_ERROR_FIELD_CHARS {
            break;
        }
        if pending_space {
            out.push(' ');
            pending_space = false;
        }
        out.push(c);
        chars += needed;
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_retry_after_seconds() {
        let now = SystemTime::now();
        assert_eq!(
            DefaultTokenFactory::parse_retry_after("30", now),
            Some(Duration::from_secs(30))
        );
        // Surrounding whitespace is trimmed.
        assert_eq!(
            DefaultTokenFactory::parse_retry_after(" 30 ", now),
            Some(Duration::from_secs(30))
        );
    }

    #[test]
    fn parse_retry_after_seconds_are_capped_at_sixty_seconds() {
        let now = SystemTime::now();
        assert_eq!(
            DefaultTokenFactory::parse_retry_after("59", now),
            Some(Duration::from_secs(59))
        );
        assert_eq!(
            DefaultTokenFactory::parse_retry_after("60", now),
            Some(Duration::from_secs(60))
        );
        // A hint above the cap is clamped to it, not dropped.
        assert_eq!(
            DefaultTokenFactory::parse_retry_after("61", now),
            Some(Duration::from_secs(60))
        );
        // One past the largest u64 is still a digit string, so it clamps too.
        assert_eq!(
            DefaultTokenFactory::parse_retry_after("18446744073709551616", now),
            Some(Duration::from_secs(60))
        );
    }

    #[test]
    fn parse_retry_after_unusable_values_are_none() {
        let now = SystemTime::now();
        // Zero sets no floor beyond the caller's own backoff.
        assert_eq!(DefaultTokenFactory::parse_retry_after("0", now), None);
        // Negative is not a digit string and not a date.
        assert_eq!(DefaultTokenFactory::parse_retry_after("-1", now), None);
        // A sign is not part of the `1*DIGIT` form, so it is not a delta.
        assert_eq!(DefaultTokenFactory::parse_retry_after("+30", now), None);
        // Junk and empty fall back to the normal backoff.
        assert_eq!(DefaultTokenFactory::parse_retry_after("abc", now), None);
        assert_eq!(DefaultTokenFactory::parse_retry_after("  ", now), None);
        assert_eq!(DefaultTokenFactory::parse_retry_after("", now), None);
    }

    #[test]
    fn parse_retry_after_http_date_future() {
        let now = SystemTime::now();
        let date = httpdate::fmt_http_date(now + Duration::from_secs(30));
        // `fmt_http_date` drops sub-seconds, so the date can sit up to 1 s
        // below `now + 30 s`; rounding up gives back exactly 30 s.
        assert_eq!(
            DefaultTokenFactory::parse_retry_after(&date, now),
            Some(Duration::from_secs(30))
        );
    }

    #[test]
    fn parse_retry_after_http_date_rounds_up_to_whole_seconds() {
        // `now` has a sub-second part, so each date is a fractional wait away.
        let base = SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_000);
        let now = base + Duration::from_millis(250);
        let at = |secs| httpdate::fmt_http_date(base + Duration::from_secs(secs));

        // 29.75 s -> 30 s, and the error text shows whole seconds.
        let hint = DefaultTokenFactory::parse_retry_after(&at(30), now);
        assert_eq!(hint, Some(Duration::from_secs(30)));
        let err = ZerobusError::TokenTemporarilyUnavailable {
            status: 429,
            retry_after: hint,
        };
        assert_eq!(
            err.to_string(),
            "Token endpoint returned 429 Too Many Requests; retry after 30 s"
        );

        // 0.75 s -> 1 s: a near date still sets a floor.
        assert_eq!(
            DefaultTokenFactory::parse_retry_after(&at(1), now),
            Some(Duration::from_secs(1))
        );
        // The cap applies after rounding: 59.75 s -> 60 s, 60.75 s -> 61 s -> 60 s.
        assert_eq!(
            DefaultTokenFactory::parse_retry_after(&at(60), now),
            Some(Duration::from_secs(60))
        );
        assert_eq!(
            DefaultTokenFactory::parse_retry_after(&at(61), now),
            Some(Duration::from_secs(60))
        );
    }

    #[test]
    fn parse_retry_after_http_date_at_now_is_none() {
        // A whole-second instant, so the formatted date round-trips exactly and
        // the "date equal to now" edge is deterministic. A date already reached
        // means "retry now", which sets no floor beyond the caller's backoff.
        let now = SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_000);
        let date = httpdate::fmt_http_date(now);
        assert_eq!(DefaultTokenFactory::parse_retry_after(&date, now), None);
    }

    #[test]
    fn parse_retry_after_http_date_past_is_none() {
        let now = SystemTime::now();
        let date = httpdate::fmt_http_date(now - Duration::from_secs(60));
        assert_eq!(DefaultTokenFactory::parse_retry_after(&date, now), None);
    }

    #[test]
    fn parse_retry_after_http_date_is_capped_at_sixty_seconds() {
        let now = SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_000);
        let date = httpdate::fmt_http_date(now + Duration::from_secs(3600));
        assert_eq!(
            DefaultTokenFactory::parse_retry_after(&date, now),
            Some(Duration::from_secs(60))
        );
    }

    #[test]
    fn classify_4xx_client_errors_are_not_retryable() {
        // 408 and 429 are the only 4xx statuses treated as temporary; the other
        // 4xx statuses, including near neighbors of 408/429, stay non-retryable.
        for status in [400, 401, 403, 407, 409, 428, 430] {
            let err = DefaultTokenFactory::classify_status_code(status, "body".to_string());
            assert!(
                matches!(err, ZerobusError::InvalidUCTokenError(_)),
                "status {status}: {err:?}"
            );
            assert!(!err.is_retryable(), "status {status}");
        }
    }

    #[test]
    fn classify_408_and_429_are_retryable_without_hint() {
        for status in [408, 429] {
            let err = DefaultTokenFactory::classify_status_code(status, "body".to_string());
            assert!(
                matches!(
                    err,
                    ZerobusError::TokenTemporarilyUnavailable {
                        status: actual,
                        retry_after: None,
                    } if actual == status
                ),
                "status {status}: {err:?}"
            );
            assert!(err.is_retryable(), "status {status}");
        }
    }

    #[test]
    fn classify_5xx_are_retryable_token_fetch_errors() {
        for status in [500, 501, 503] {
            let err = DefaultTokenFactory::classify_status_code(status, "body".to_string());
            assert!(
                matches!(err, ZerobusError::TokenFetchError(_)),
                "status {status}: {err:?}"
            );
            assert!(err.is_retryable(), "status {status}");
        }
    }

    #[test]
    fn oauth_token_debug_redacts_access_token() {
        let token = OAuthToken {
            access_token: "secret-token-value".to_string(),
            expires_at: None,
        };
        let debug = format!("{token:?}");
        assert!(!debug.contains("secret-token-value"), "{debug}");
        assert!(debug.contains("<redacted>"), "{debug}");
    }

    #[test]
    fn test_parse_table_name_valid() {
        let result = DefaultTokenFactory::parse_table_name("catalog_1.schema_2.table_3");
        assert!(result.is_ok());
        let (catalog, schema, table) = result.unwrap();
        assert_eq!(catalog, "catalog_1");
        assert_eq!(schema, "schema_2");
        assert_eq!(table, "table_3");
    }

    #[test]
    fn test_parse_expires_in() {
        // A JSON integer parses to that many seconds.
        let integer = serde_json::json!({ "expires_in": 3600 });
        assert_eq!(
            DefaultTokenFactory::parse_expires_in(&integer),
            Some(Duration::from_secs(3600))
        );

        // A quoted integer parses to the same value.
        let quoted = serde_json::json!({ "expires_in": "3600" });
        assert_eq!(
            DefaultTokenFactory::parse_expires_in(&quoted),
            Some(Duration::from_secs(3600))
        );

        // Surrounding whitespace in the string is trimmed.
        let padded = serde_json::json!({ "expires_in": " 3600 " });
        assert_eq!(
            DefaultTokenFactory::parse_expires_in(&padded),
            Some(Duration::from_secs(3600))
        );

        // Absent, zero, and negative all yield no TTL.
        let missing = serde_json::json!({});
        assert_eq!(DefaultTokenFactory::parse_expires_in(&missing), None);

        let zero = serde_json::json!({ "expires_in": 0 });
        assert_eq!(DefaultTokenFactory::parse_expires_in(&zero), None);

        let negative = serde_json::json!({ "expires_in": -1 });
        assert_eq!(DefaultTokenFactory::parse_expires_in(&negative), None);

        // A fractional value is not a whole number of seconds.
        let fractional = serde_json::json!({ "expires_in": 3600.9 });
        assert_eq!(DefaultTokenFactory::parse_expires_in(&fractional), None);

        // A non-numeric string yields no TTL.
        let non_numeric = serde_json::json!({ "expires_in": "abc" });
        assert_eq!(DefaultTokenFactory::parse_expires_in(&non_numeric), None);
    }

    #[test]
    fn test_is_usable_as_header() {
        // A normal JWT-shaped token is a valid header value.
        assert!(DefaultTokenFactory::is_usable_as_header(
            "eyJhbGciOiJSUzI1NiJ9.eyJzdWIiOiIxIn0.sig-_value"
        ));
        // Control characters (e.g. an embedded newline) make it unusable.
        assert!(!DefaultTokenFactory::is_usable_as_header("bad\ntoken"));
        assert!(!DefaultTokenFactory::is_usable_as_header("bad\0token"));
    }

    /// Looks up the single value for `key` in a form-param list, asserting it is
    /// present exactly once.
    fn param<'a>(params: &'a [(&str, String)], key: &str) -> &'a str {
        let matches: Vec<&str> = params
            .iter()
            .filter(|(k, _)| *k == key)
            .map(|(_, v)| v.as_str())
            .collect();
        assert_eq!(
            matches.len(),
            1,
            "expected exactly one '{}' param, found {}",
            key,
            matches.len()
        );
        matches[0]
    }

    fn has_param(params: &[(&str, String)], key: &str) -> bool {
        params.iter().any(|(k, _)| *k == key)
    }

    /// The Zerobus-scoped parameters (scope, resource, authorization_details)
    /// must be byte-identical between the client-credentials grant and the
    /// token-exchange grant. This is the parity guarantee the refactor exists to
    /// enforce.
    #[test]
    fn client_credentials_and_exchange_share_identical_zerobus_scoping() {
        let table = "cat.sch.tbl";
        let workspace = "1234567890";

        let cc = DefaultTokenFactory::client_credentials_form_params(table, workspace).unwrap();
        let ex =
            DefaultTokenFactory::exchange_form_params(table, Some("sp-id"), "idp-jwt", workspace)
                .unwrap();

        for key in ["scope", "resource", "authorization_details"] {
            assert_eq!(
                param(&cc, key),
                param(&ex, key),
                "'{}' must match across grants",
                key
            );
        }
    }

    #[test]
    fn client_credentials_form_params_shape() {
        let params =
            DefaultTokenFactory::client_credentials_form_params("cat.sch.tbl", "42").unwrap();

        assert_eq!(param(&params, "grant_type"), "client_credentials");
        assert_eq!(param(&params, "scope"), "all-apis");
        assert_eq!(
            param(&params, "resource"),
            "api://databricks/workspaces/42/zerobusDirectWriteApi"
        );
        // The token-exchange-only params must never appear on this grant.
        assert!(!has_param(&params, "subject_token"));
        assert!(!has_param(&params, "subject_token_type"));

        // authorization_details is downscoped to the specific table.
        let details: serde_json::Value =
            serde_json::from_str(param(&params, "authorization_details")).unwrap();
        assert_eq!(details[2]["object_full_path"], "cat.sch.tbl");
        assert_eq!(details[2]["operations"][0], "zerobuswrite");
    }

    #[test]
    fn table_read_form_params_shape() {
        let params = DefaultTokenFactory::table_read_form_params("cat.sch.tbl").unwrap();

        assert_eq!(param(&params, "grant_type"), "client_credentials");
        assert_eq!(param(&params, "scope"), "all-apis");
        // Not scoped to Zerobus: the token is for the Unity Catalog REST API.
        assert!(!has_param(&params, "resource"));

        let details: serde_json::Value =
            serde_json::from_str(param(&params, "authorization_details")).unwrap();
        assert_eq!(details[0]["privileges"], serde_json::json!(["USE CATALOG"]));
        assert_eq!(details[0]["object_full_path"], "cat");
        assert_eq!(details[1]["privileges"], serde_json::json!(["USE SCHEMA"]));
        assert_eq!(details[1]["object_full_path"], "cat.sch");
        assert_eq!(details[2]["privileges"], serde_json::json!(["SELECT"]));
        assert_eq!(details[2]["object_full_path"], "cat.sch.tbl");
        assert!(details[2].get("operations").is_none());
    }

    #[test]
    fn exchange_form_params_without_client_id_is_account_level() {
        // Account-level federation: no client_id in the request.
        let params =
            DefaultTokenFactory::exchange_form_params("cat.sch.tbl", None, "idp-jwt-token", "99")
                .unwrap();

        assert_eq!(
            param(&params, "grant_type"),
            "urn:ietf:params:oauth:grant-type:token-exchange"
        );
        assert_eq!(param(&params, "subject_token"), "idp-jwt-token");
        assert_eq!(
            param(&params, "subject_token_type"),
            "urn:ietf:params:oauth:token-type:jwt"
        );
        assert!(
            !has_param(&params, "client_id"),
            "account-level federation must omit client_id"
        );
        // Client-credentials-only auth is never sent on the exchange grant.
        assert!(!has_param(&params, "client_secret"));
    }

    #[test]
    fn exchange_form_params_with_client_id_is_workload_identity() {
        // Workload identity federation: client_id names the SP.
        let params = DefaultTokenFactory::exchange_form_params(
            "cat.sch.tbl",
            Some("sp-client-id-uuid"),
            "idp-jwt-token",
            "99",
        )
        .unwrap();

        assert_eq!(
            param(&params, "grant_type"),
            "urn:ietf:params:oauth:grant-type:token-exchange"
        );
        assert_eq!(param(&params, "client_id"), "sp-client-id-uuid");
        assert_eq!(param(&params, "subject_token"), "idp-jwt-token");
    }

    #[test]
    fn exchange_form_params_rejects_bad_table_name() {
        let err = DefaultTokenFactory::exchange_form_params("not_three_parts", None, "jwt", "1");
        assert!(matches!(err, Err(ZerobusError::InvalidTableName(_))));
    }

    #[test]
    fn test_parse_table_name_invalid() {
        let invalid_cases = vec![
            ("catalog.schema.table.extra", "exactly 3 parts"),
            ("catalog.schema.table.with.dots", "exactly 3 parts"),
            ("catalog", "exactly 3 parts"),
            ("catalog.schema", "exactly 3 parts"),
            ("", "exactly 3 parts"),
            (".schema.table", "Catalog name cannot be empty"),
            ("catalog..table", "Schema name cannot be empty"),
            ("catalog.schema.", "Table name cannot be empty"),
            ("..", "Catalog name cannot be empty"),
            ("..table", "Catalog name cannot be empty"),
            ("catalog..", "Schema name cannot be empty"),
        ];

        for (input, expected_error) in invalid_cases {
            let result = DefaultTokenFactory::parse_table_name(input);
            assert!(
                result.is_err(),
                "Expected '{}' to be invalid, but it was parsed successfully",
                input
            );
            match result {
                Err(ZerobusError::InvalidTableName(msg)) => {
                    assert!(
                        msg.contains(expected_error),
                        "For input '{}', expected error to contain '{}', but got: '{}'",
                        input,
                        expected_error,
                        msg
                    );
                }
                _ => panic!("Expected InvalidTableName error for '{}'", input),
            }
        }
    }

    /// Builds a syntactically-valid JWT (`header.payload.signature`) whose
    /// payload carries the given `exp` claim. Only the payload is meaningful;
    /// the header and signature segments are dummies.
    fn jwt_with_exp(exp_secs: u64) -> String {
        let payload = URL_SAFE_NO_PAD.encode(format!(r#"{{"exp":{}}}"#, exp_secs));
        format!("eyJhbGciOiJub25lIn0.{}.sig", payload)
    }

    /// Like [`jwt_with_exp`] but base64url-encodes the payload WITH padding
    /// (`=`), which the spec permits and some issuers emit. The extra claim makes
    /// the payload length not a multiple of 3, so the encoding actually carries
    /// padding (asserted, so a future content change can't silently drop it).
    fn jwt_with_padded_exp(exp_secs: u64) -> String {
        let payload = URL_SAFE.encode(format!(r#"{{"exp":{},"iss":"z"}}"#, exp_secs));
        assert!(
            payload.ends_with('='),
            "test helper must produce a padded payload, got {payload}"
        );
        format!("eyJhbGciOiJub25lIn0.{}.sig", payload)
    }

    /// Like [`jwt_with_exp`] but `exp` is a non-integer NumericDate (a JSON
    /// float), which RFC 7519 permits.
    fn jwt_with_float_exp(exp_secs: f64) -> String {
        let payload = URL_SAFE_NO_PAD.encode(format!(r#"{{"exp":{}}}"#, exp_secs));
        format!("eyJhbGciOiJub25lIn0.{}.sig", payload)
    }

    fn now_secs() -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs()
    }

    #[test]
    fn ttl_capped_to_subject_jwt_when_shorter() {
        let subject = jwt_with_exp(now_secs() + 120);
        let capped =
            DefaultTokenFactory::cap_ttl_to_subject_jwt(Some(Duration::from_secs(3600)), &subject)
                .unwrap();
        // Capped to the subject's ~120s remaining, never the UC-reported 3600s.
        assert!(
            capped <= Duration::from_secs(120) && capped >= Duration::from_secs(110),
            "expected ~120s, got {:?}",
            capped
        );
    }

    #[test]
    fn ttl_uses_expires_in_when_subject_jwt_longer() {
        let subject = jwt_with_exp(now_secs() + 7200);
        let capped =
            DefaultTokenFactory::cap_ttl_to_subject_jwt(Some(Duration::from_secs(3600)), &subject);
        // Subject outlives the UC-reported lifetime, so expires_in is unchanged.
        assert_eq!(capped, Some(Duration::from_secs(3600)));
    }

    #[test]
    fn ttl_falls_back_when_subject_is_not_a_jwt() {
        let capped = DefaultTokenFactory::cap_ttl_to_subject_jwt(
            Some(Duration::from_secs(3600)),
            "opaque-not-a-jwt",
        );
        assert_eq!(capped, Some(Duration::from_secs(3600)));
    }

    #[test]
    fn ttl_absent_expires_in_stays_absent() {
        let subject = jwt_with_exp(now_secs() + 120);
        assert_eq!(
            DefaultTokenFactory::cap_ttl_to_subject_jwt(None, &subject),
            None
        );
    }

    #[test]
    fn ttl_capped_to_zero_when_subject_already_expired() {
        // A decodable subject whose `exp` is already past caps the TTL to zero, so
        // the cache treats the exchanged token as dead on arrival and re-mints
        // rather than caching a token past its subject's expiry for up to an hour.
        let subject = jwt_with_exp(now_secs() - 60);
        let capped =
            DefaultTokenFactory::cap_ttl_to_subject_jwt(Some(Duration::from_secs(3600)), &subject);
        assert_eq!(capped, Some(Duration::ZERO));
    }

    #[test]
    fn ttl_capped_when_subject_jwt_payload_is_padded() {
        // A padded base64url payload must still decode, so the cap applies. Before
        // the padded-fallback fix this decode failed and the TTL silently kept the
        // UC-reported 3600s.
        let subject = jwt_with_padded_exp(now_secs() + 120);
        let capped =
            DefaultTokenFactory::cap_ttl_to_subject_jwt(Some(Duration::from_secs(3600)), &subject)
                .unwrap();
        assert!(
            capped <= Duration::from_secs(120) && capped >= Duration::from_secs(110),
            "expected ~120s from a padded payload, got {:?}",
            capped
        );
    }

    #[test]
    fn ttl_capped_when_subject_jwt_exp_is_a_float() {
        // A non-integer NumericDate (float `exp`) must still be read, so the cap
        // applies. Before accepting floats, `as_u64` returned None and the TTL
        // silently kept the UC-reported 3600s.
        let subject = jwt_with_float_exp((now_secs() + 120) as f64 + 0.5);
        let capped =
            DefaultTokenFactory::cap_ttl_to_subject_jwt(Some(Duration::from_secs(3600)), &subject)
                .unwrap();
        assert!(
            capped <= Duration::from_secs(121) && capped >= Duration::from_secs(110),
            "expected ~120s from a float exp, got {:?}",
            capped
        );
    }

    #[test]
    fn ttl_capped_to_zero_when_subject_jwt_exp_is_a_negative_float() {
        // A finite non-positive NumericDate is a readable already-expired subject,
        // so it must clamp to ZERO (dead on arrival, re-mint) like an integer past
        // `exp`. Before clamping, `as_u64` missed the negative value and the
        // `>= 0.0` guard returned None, silently dropping the cap and keeping 3600s.
        let subject = jwt_with_float_exp(-1.0);
        let capped =
            DefaultTokenFactory::cap_ttl_to_subject_jwt(Some(Duration::from_secs(3600)), &subject);
        assert_eq!(capped, Some(Duration::ZERO));
    }

    const SENTINEL: &str = "sentinel-secret-9f3a";

    /// Serves every request with `status` and `body` after reading the whole
    /// request, and returns the base URL.
    fn error_endpoint(status: u16, body: &[u8]) -> String {
        error_endpoint_with_length(status, body, body.len())
    }

    /// Like [`error_endpoint`], but declares `declared_len` bytes of body, so a
    /// shorter `body` is cut off mid-response.
    fn error_endpoint_with_length(status: u16, body: &[u8], declared_len: usize) -> String {
        let mut response = format!(
            "HTTP/1.1 {status} Error\r\nContent-Type: application/json\r\nContent-Length: {declared_len}\r\nConnection: close\r\n\r\n"
        )
        .into_bytes();
        response.extend_from_slice(body);
        raw_endpoint(response)
    }

    /// Answers every request with the raw `response` bytes after reading the
    /// whole request, and returns the base URL.
    fn raw_endpoint(response: Vec<u8>) -> String {
        use std::io::{Read, Write};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut stream) = stream else { continue };
                stream
                    .set_read_timeout(Some(Duration::from_secs(5)))
                    .unwrap();
                let mut request = Vec::new();
                let mut buf = [0u8; 4096];
                loop {
                    let n = stream.read(&mut buf).unwrap_or(0);
                    if n == 0 {
                        break;
                    }
                    request.extend_from_slice(&buf[..n]);
                    let Some(head_len) = request.windows(4).position(|w| w == b"\r\n\r\n") else {
                        continue;
                    };
                    let head = String::from_utf8_lossy(&request[..head_len]).to_ascii_lowercase();
                    let body_len = head
                        .lines()
                        .find_map(|line| line.strip_prefix("content-length:"))
                        .and_then(|value| value.trim().parse::<usize>().ok())
                        .unwrap_or(0);
                    if request.len() >= head_len + 4 + body_len {
                        break;
                    }
                }
                let _ = stream.write_all(&response);
            }
        });
        url
    }

    /// Runs the same failing response through every token request path.
    async fn all_path_errors(status: u16, body: &[u8]) -> Vec<ZerobusError> {
        errors_from(error_endpoint(status, body)).await
    }

    async fn errors_from(url: String) -> Vec<ZerobusError> {
        let table = "main.default.events";
        let client_credentials =
            DefaultTokenFactory::fetch_token_inner(&url, table, "id", "secret", "123")
                .await
                .err()
                .unwrap();
        let exchange =
            DefaultTokenFactory::fetch_exchanged_token_inner(&url, table, None, "subject", "123")
                .await
                .err()
                .unwrap();
        let read_token = crate::schema::fetch_uc_read_token(
            &url,
            table,
            "id",
            "secret",
            &crate::schema::SchemaFetchOptions::default(),
        )
        .await
        .err()
        .unwrap();
        vec![client_credentials, exchange, read_token]
    }

    #[tokio::test]
    async fn token_error_reports_status_error_and_description() {
        let body =
            br#"{"error":"invalid_client","error_description":"Client authentication failed"}"#;
        for err in all_path_errors(401, body).await {
            assert!(matches!(err, ZerobusError::InvalidUCTokenError(_)));
            assert_eq!(
                err.to_string(),
                "Specified UC token is in invalid format: Client error (401): error: invalid_client, error_description: Client authentication failed."
            );
        }
        for err in all_path_errors(503, body).await {
            assert!(matches!(err, ZerobusError::TokenFetchError(_)));
            assert!(err.is_retryable());
            assert!(err
                .to_string()
                .contains("Unity catalog server error (503): error: invalid_client"));
        }
    }

    #[tokio::test]
    async fn token_error_reports_databricks_error_shape() {
        let body = br#"{"error_code":"403","message":"Source IP address is blocked","extra":"sentinel-secret-9f3a"}"#;
        for err in all_path_errors(403, body).await {
            let text = err.to_string();
            assert!(
                text.ends_with(
                    "Client error (403): error_code: 403, message: Source IP address is blocked."
                ),
                "{text}"
            );
            assert!(!text.contains(SENTINEL));
        }
    }

    #[tokio::test]
    async fn token_error_never_includes_other_body_content() {
        let bodies = [
            format!("upstream said: Bearer {SENTINEL}"),
            format!(
                r#"{{"error":"invalid_grant","access_token":"{SENTINEL}","detail":"{SENTINEL}"}}"#
            ),
            format!(r#"{{"error":{{"nested":"{SENTINEL}"}},"error_description":["{SENTINEL}"]}}"#),
            format!(r#"{{"error":"bad\u0000","error_description":"{SENTINEL}"#),
        ];
        for body in &bodies {
            for status in [400, 502] {
                for err in all_path_errors(status, body.as_bytes()).await {
                    for text in [err.to_string(), format!("{err:?}")] {
                        assert!(!text.contains(SENTINEL), "leaked in: {text}");
                    }
                }
            }
        }
        for err in all_path_errors(400, bodies[0].as_bytes()).await {
            assert!(err
                .to_string()
                .ends_with("Client error (400): response body omitted."));
        }
    }

    #[tokio::test]
    async fn token_error_omits_invalid_utf8_instead_of_repairing_it() {
        let body = b"{\"error\":\"bad\xff\",\"error_description\":\"x\"}";
        for err in all_path_errors(400, body).await {
            assert!(err
                .to_string()
                .ends_with("Client error (400): response body omitted."));
        }
    }

    #[tokio::test]
    async fn token_error_caps_and_flattens_both_fields() {
        let body = serde_json::json!({
            "error": format!("a\r\nb\u{1b}c{}", "\u{e9}".repeat(300)),
            "error_description": format!("\u{202e}x\ty\u{200b}z {}", "\u{1f600}".repeat(300)),
        })
        .to_string();
        let expected_error: String = format!("a b c{}", "\u{e9}".repeat(300))
            .chars()
            .take(256)
            .collect();
        let expected_description: String = format!("x y z {}", "\u{1f600}".repeat(300))
            .chars()
            .take(256)
            .collect();
        let expected = format!(
            "Client error (400): error: {expected_error}, error_description: {expected_description}."
        );
        for err in all_path_errors(400, body.as_bytes()).await {
            assert!(err.to_string().ends_with(&expected), "{err}");
        }
    }

    #[test]
    fn sanitize_error_field_flattens_every_invisible_class() {
        let separators = [
            ' ',
            '\u{a0}',
            '\u{2028}',
            '\u{2029}',
            '\n',
            '\t',
            '\u{85}',
            '\u{ad}',
            '\u{61c}',
            '\u{180e}',
            '\u{200b}',
            '\u{200f}',
            '\u{202a}',
            '\u{202e}',
            '\u{2060}',
            '\u{2064}',
            '\u{2066}',
            '\u{2069}',
            '\u{206a}',
            '\u{206f}',
            '\u{feff}',
            '\u{fff9}',
            '\u{fffb}',
            '\u{e0000}',
            '\u{e0069}',
            '\u{e007f}',
        ];
        for c in separators {
            assert_eq!(sanitize_error_field(&format!("a{c}b")), "a b", "{c:?}");
            assert_eq!(
                sanitize_error_field(&format!("{c}a{c}{c} {c}b{c}")),
                "a b",
                "{c:?}"
            );
        }
        assert_eq!(sanitize_error_field("a   b"), "a b");
        for c in ['\u{ac}', '\u{2065}', '\u{2070}', '\u{e0080}'] {
            let kept = format!("a{c}b");
            assert_eq!(sanitize_error_field(&kept), kept, "{c:?}");
        }
    }

    #[test]
    fn sanitize_error_field_cap_never_ends_in_a_space() {
        let cap = MAX_OAUTH_ERROR_FIELD_CHARS;
        let exact = "a".repeat(cap);
        assert_eq!(sanitize_error_field(&exact), exact);
        assert_eq!(sanitize_error_field(&format!("{exact}b")), exact);
        let spaced = format!("{} b", "a".repeat(cap - 1));
        assert_eq!(sanitize_error_field(&spaced), "a".repeat(cap - 1));
        let fits = format!("{} b", "a".repeat(cap - 2));
        assert_eq!(
            sanitize_error_field(&fits),
            format!("{} b", "a".repeat(cap - 2))
        );
    }

    #[tokio::test]
    async fn token_error_omits_a_body_over_the_read_limit() {
        let filler = "z".repeat(16 * 1024);
        let body = format!(r#"{{"error":"invalid_client","detail":"{filler}"}}"#);
        for err in all_path_errors(400, body.as_bytes()).await {
            assert!(
                err.to_string()
                    .ends_with("Client error (400): response body omitted."),
                "{err}"
            );
        }
        let within = format!(
            r#"{{"error":"invalid_client","detail":"{}"}}"#,
            "z".repeat(1000)
        );
        for err in all_path_errors(400, within.as_bytes()).await {
            assert!(err.to_string().ends_with("error: invalid_client."), "{err}");
        }
    }

    #[test]
    fn oauth_error_details_handles_partial_and_empty_fields() {
        let details = |body: &str| oauth_error_details(Some(body.as_bytes()));
        assert_eq!(
            details(r#"{"error":"invalid_scope"}"#),
            "error: invalid_scope"
        );
        assert_eq!(
            details(r#"{"error_description":"nope"}"#),
            "error_description: nope"
        );
        assert_eq!(
            details(r#"{"message":"m","error":"e","error_code":"c"}"#),
            "error: e, error_code: c, message: m"
        );
        assert_eq!(details(r#"{"error":""}"#), "response body omitted");
        assert_eq!(details(r#"{"error":7}"#), "response body omitted");
        assert_eq!(details(""), "response body omitted");
        assert_eq!(oauth_error_details(None), "response body unreadable");
    }

    #[tokio::test]
    async fn token_redirect_error_is_capped() {
        let pad = "a".repeat(2 * MAX_OAUTH_ERROR_FIELD_CHARS);
        let url = raw_endpoint(
            format!(
                "HTTP/1.1 307 Temporary Redirect\r\nLocation: /oidc/v1/token?pad={pad}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            )
            .into_bytes(),
        );
        let table = "main.default.events";
        // The UC read-token mint doesn't follow redirects, so only these two
        // paths reach reqwest's redirect error.
        let client_credentials =
            DefaultTokenFactory::fetch_token_inner(&url, table, "id", "secret", "123")
                .await
                .err()
                .unwrap();
        let exchange =
            DefaultTokenFactory::fetch_exchanged_token_inner(&url, table, None, "subject", "123")
                .await
                .err()
                .unwrap();
        for err in [client_credentials, exchange] {
            let ZerobusError::InvalidUCTokenError(message) = &err else {
                panic!("expected InvalidUCTokenError, got {err:?}");
            };
            let detail = message
                .strip_prefix("Request failed: ")
                .unwrap_or_else(|| panic!("{message}"));
            assert!(detail.starts_with("error following redirect"), "{detail}");
            assert_eq!(
                detail.chars().count(),
                MAX_OAUTH_ERROR_FIELD_CHARS,
                "{detail}"
            );
        }
    }

    #[tokio::test]
    async fn token_error_reports_unreadable_body() {
        let url = error_endpoint_with_length(400, b"abc", 500);
        for err in errors_from(url).await {
            assert!(
                err.to_string()
                    .ends_with("Client error (400): response body unreadable."),
                "{err}"
            );
        }
    }
}
