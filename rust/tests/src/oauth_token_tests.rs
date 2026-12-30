//! Integration tests for OAuth token minting, caching and retry.
//!
//! These exercise the real minting path end to end: the SDK's `reqwest` client
//! POSTs to a loopback mock Unity Catalog endpoint (`mock_oauth`), the response
//! flows through `DefaultTokenFactory` into the shared `TokenCache`, and back
//! out through `OAuthHeadersProvider`.
//!
//! Behavior is induced from the server side — the mock varies `expires_in`, the
//! HTTP status, headers such as `Retry-After`, and response timing — and
//! asserted from the client side via the returned token and `mock_oauth`'s
//! mint counter (how many times the SDK hit the endpoint rather than serving
//! from cache).

use zerobus_test_support::flight::scripted;
mod mock_oauth;
mod utils;

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use databricks_zerobus_ingest_sdk::{
    HeadersProvider, NoTlsConfig, OAuthHeadersProvider, ZerobusError, ZerobusSdk,
};

use futures::future::join_all;
use mock_oauth::{start_mock_oauth_server, MockTokenResponse};
use utils::{run_with_paused_time_watchdog_timeout, setup_tracing};
use zerobus_test_support::grpc::{start_mock_server, MockResponse};

const TABLE_NAME: &str = "catalog.schema.orders";
const OTHER_TABLE: &str = "catalog.schema.events";
const CLIENT_ID: &str = "test-client-id";
const CLIENT_SECRET: &str = "test-client-secret";
const WORKSPACE_ID: &str = "test-workspace";

/// Builds an `OAuthHeadersProvider` with its own cache, pointed at the mock UC
/// endpoint. This standalone provider is enough for the pure token-cache tests
/// (no stream, no gRPC server).
fn oauth_provider(uc_url: String) -> OAuthHeadersProvider {
    OAuthHeadersProvider::new(
        CLIENT_ID.to_string(),
        CLIENT_SECRET.to_string(),
        TABLE_NAME.to_string(),
        WORKSPACE_ID.to_string(),
        uc_url,
    )
}

/// Extracts the bearer token from a set of provider headers.
fn bearer_token(headers: &HashMap<&'static str, String>) -> String {
    headers
        .get("authorization")
        .and_then(|value| value.strip_prefix("Bearer "))
        .expect("headers must carry a Bearer authorization")
        .to_string()
}

/// Token minting and caching through the real HTTP path, without a stream.
mod token_minting_and_caching_tests {
    use super::*;

    #[tokio::test]
    async fn mints_once_then_serves_from_cache() {
        setup_tracing();
        let (oauth, uc_url) = start_mock_oauth_server().await;
        oauth
            .set_responses(vec![MockTokenResponse::ok("token-1")])
            .await;
        let provider = oauth_provider(uc_url);

        let first = bearer_token(&provider.get_headers().await.unwrap());
        let second = bearer_token(&provider.get_headers().await.unwrap());

        assert_eq!(first, "token-1");
        assert_eq!(
            second, "token-1",
            "the second call must serve the cached token"
        );
        assert_eq!(
            oauth.mint_count(),
            1,
            "a cached token must not be re-minted"
        );
    }

    #[tokio::test]
    async fn quoted_expires_in_is_cached() {
        setup_tracing();
        let (oauth, uc_url) = start_mock_oauth_server().await;
        // UC returns expires_in as a quoted string; caching must still kick in.
        oauth
            .set_responses(vec![
                MockTokenResponse::ok("token-1").with_expires_in(Some("\"3600\""))
            ])
            .await;
        let provider = oauth_provider(uc_url);

        provider.get_headers().await.unwrap();
        provider.get_headers().await.unwrap();

        assert_eq!(
            oauth.mint_count(),
            1,
            "a quoted expires_in must parse to a TTL and enable caching"
        );
    }

    #[tokio::test]
    async fn missing_expires_in_is_not_cached() {
        setup_tracing();
        let (oauth, uc_url) = start_mock_oauth_server().await;
        oauth
            .set_responses(vec![
                MockTokenResponse::ok("token-1").with_expires_in(None),
                MockTokenResponse::ok("token-2"),
            ])
            .await;
        let provider = oauth_provider(uc_url);

        let first = bearer_token(&provider.get_headers().await.unwrap());
        let second = bearer_token(&provider.get_headers().await.unwrap());

        assert_eq!(first, "token-1");
        assert_eq!(
            second, "token-2",
            "a token with no TTL is not cacheable, so the next call re-mints"
        );
        assert_eq!(oauth.mint_count(), 2);
    }

    #[tokio::test]
    async fn server_error_surfaces_as_retryable() {
        setup_tracing();
        let (oauth, uc_url) = start_mock_oauth_server().await;
        oauth
            .set_responses(vec![MockTokenResponse::error(503, "upstream unavailable")])
            .await;
        let provider = oauth_provider(uc_url);

        let err = provider
            .get_headers()
            .await
            .expect_err("a 5xx response must fail the mint");
        assert!(
            matches!(err, ZerobusError::TokenFetchError(_)),
            "got {err:?}"
        );
        assert!(err.is_retryable(), "a 5xx token error is retryable");
    }

    #[tokio::test]
    async fn client_error_surfaces_as_non_retryable() {
        setup_tracing();
        let (oauth, uc_url) = start_mock_oauth_server().await;
        oauth
            .set_responses(vec![MockTokenResponse::error(401, "invalid_client")])
            .await;
        let provider = oauth_provider(uc_url);

        let err = provider
            .get_headers()
            .await
            .expect_err("a 4xx response must fail the mint");
        assert!(
            matches!(err, ZerobusError::InvalidUCTokenError(_)),
            "got {err:?}"
        );
        assert!(!err.is_retryable(), "a 4xx token error is not retryable");
    }

    #[tokio::test]
    async fn redirect_is_not_followed() {
        setup_tracing();
        let (oauth, uc_url) = start_mock_oauth_server().await;
        let (target, target_url) = start_mock_oauth_server().await;
        let location = format!("{target_url}/oidc/v1/token");
        oauth
            .set_responses(vec![
                MockTokenResponse::error(307, "").with_header("Location", &location)
            ])
            .await;
        let provider = oauth_provider(uc_url);

        let err = provider
            .get_headers()
            .await
            .expect_err("a redirect must fail the mint");
        assert!(
            matches!(err, ZerobusError::InvalidUCEndpointError(ref msg)
                if msg.contains("redirected (307)") && msg.contains(&location)),
            "got {err:?}"
        );
        assert!(!err.is_retryable(), "a redirect is not retryable");
        assert_eq!(oauth.mint_count(), 1);
        assert_eq!(
            target.mint_count(),
            0,
            "the credentials must not reach the redirect target"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn hung_mint_times_out_as_retryable() {
        run_with_paused_time_watchdog_timeout(
            async {
                setup_tracing();
                let (oauth, uc_url) = start_mock_oauth_server().await;
                let request_armed = Arc::new(tokio::sync::Notify::new());
                oauth
                    .set_responses(vec![MockTokenResponse::Hang.signalling(&request_armed)])
                    .await;
                let provider = oauth_provider(uc_url);
                let mint = provider.get_headers();
                tokio::pin!(mint);
                // Start the clock only once the mock holds the request.
                tokio::select! {
                    result = &mut mint => panic!("the mint ended before the request arrived: {result:?}"),
                    () = request_armed.notified() => {}
                }
                tokio::time::advance(Duration::from_millis(29_999)).await;
                assert!(
                    futures::poll!(&mut mint).is_pending(),
                    "the token request must wait for its 30 s timeout"
                );
                tokio::time::advance(Duration::from_millis(2)).await;
                let err = mint
                    .await
                    .expect_err("a hung token endpoint must fail the mint");
                assert!(
                    matches!(err, ZerobusError::TokenFetchError(ref msg) if msg.contains("timed out")),
                    "got {err:?}"
                );
                assert!(err.is_retryable());
                assert_eq!(oauth.mint_count(), 1);
            },
            Duration::from_secs(60),
        )
        .await;
    }

    #[tokio::test]
    async fn invalidate_forces_a_remint() {
        setup_tracing();
        let (oauth, uc_url) = start_mock_oauth_server().await;
        oauth
            .set_responses(vec![
                MockTokenResponse::ok("token-1"),
                MockTokenResponse::ok("token-2"),
            ])
            .await;
        let provider = oauth_provider(uc_url);

        let first = bearer_token(&provider.get_headers().await.unwrap());
        provider.invalidate().await;
        let second = bearer_token(&provider.get_headers().await.unwrap());

        assert_eq!(first, "token-1");
        assert_eq!(
            second, "token-2",
            "invalidate must drop the rejected token so the next call re-mints"
        );
        assert_eq!(oauth.mint_count(), 2);
    }

    #[tokio::test]
    async fn proactive_refresh_replaces_the_cached_token() {
        setup_tracing();
        let (oauth, uc_url) = start_mock_oauth_server().await;
        // token-1 has a short 4s TTL; the refresh lead time scales to
        // min(300s buffer, 4s/2) = 2s, so once ~3s of its life has elapsed it is
        // inside its refresh window and the next call proactively refreshes it.
        // token-2 is long-lived so the third call is a plain cache hit. This is the
        // successful-refresh path (the hung/backoff tests exercise a *failing* one).
        oauth
            .set_responses(vec![
                MockTokenResponse::ok("token-1").with_expires_in(Some("4")),
                MockTokenResponse::ok("token-2"),
            ])
            .await;
        let provider = oauth_provider(uc_url);

        let first = bearer_token(&provider.get_headers().await.unwrap());
        // Let token-1 age into its (scaled) refresh window without expiring.
        tokio::time::sleep(Duration::from_secs(3)).await;
        let second = bearer_token(&provider.get_headers().await.unwrap());
        let third = bearer_token(&provider.get_headers().await.unwrap());

        assert_eq!(first, "token-1", "cold miss mints token-1");
        assert_eq!(
            second, "token-2",
            "the in-window token is proactively refreshed to token-2"
        );
        assert_eq!(
            third, "token-2",
            "the refreshed token is then cached and reused"
        );
        assert_eq!(
            oauth.mint_count(),
            2,
            "a cold mint plus one refresh, and no mint on the third call"
        );
    }

    #[tokio::test]
    async fn dead_on_arrival_token_surfaces_retryable_error() {
        setup_tracing();
        let (oauth, uc_url) = start_mock_oauth_server().await;
        // A 1s token delivered ~1.2s late is already past its start-anchored expiry.
        // On a cold miss (no token to fall back to) it must surface a retryable error
        // rather than be cached.
        oauth
            .set_responses(vec![MockTokenResponse::ok("token-1")
                .with_expires_in(Some("1"))
                .with_delay(Duration::from_millis(1200))])
            .await;
        let provider = oauth_provider(uc_url);

        let err = provider
            .get_headers()
            .await
            .expect_err("a dead-on-arrival token must fail the cold miss");
        assert!(
            matches!(err, ZerobusError::TokenFetchError(_)),
            "got {err:?}"
        );
        assert!(
            err.is_retryable(),
            "a dead-on-arrival token is a retryable fetch error"
        );
        assert_eq!(oauth.mint_count(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn dead_on_arrival_refresh_falls_back_to_cached() {
        run_with_paused_time_watchdog_timeout(
            async {
                setup_tracing();
                let (oauth, uc_url) = start_mock_oauth_server().await;
                let refresh_armed = Arc::new(tokio::sync::Notify::new());
                oauth
                    .set_responses(vec![
                        MockTokenResponse::ok("token-1").with_expires_in(Some("6")),
                        MockTokenResponse::ok("token-2")
                            .with_expires_in(Some("1"))
                            .with_delay(Duration::from_millis(1200))
                            .signalling(&refresh_armed),
                    ])
                    .await;
                let provider = oauth_provider(uc_url);
                let first = bearer_token(&provider.get_headers().await.unwrap());
                tokio::time::advance(Duration::from_secs(4)).await;
                let refresh = provider.get_headers();
                tokio::pin!(refresh);
                tokio::select! {
                    result = &mut refresh => panic!("refresh ended before reply: {result:?}"),
                    () = refresh_armed.notified() => {}
                }
                // The new token expires after 1 s from mint start; the seed still
                // has 799 ms left when this delayed response arrives.
                tokio::time::advance(Duration::from_millis(1201)).await;
                let second = bearer_token(&refresh.await.unwrap());
                assert_eq!(first, "token-1");
                assert_eq!(
                    second, "token-1",
                    "the dead-on-arrival refresh must not be served"
                );
                assert_eq!(oauth.mint_count(), 2);
            },
            Duration::from_secs(60),
        )
        .await;
    }

    #[tokio::test]
    async fn unusable_token_is_rejected() {
        setup_tracing();
        let (oauth, uc_url) = start_mock_oauth_server().await;
        // A token carrying a control character cannot be an HTTP header value, so the
        // factory must reject it before it is ever cached. (The raw string embeds a
        // JSON `\n` escape, so the response parses but the token contains a newline.)
        oauth
            .set_responses(vec![MockTokenResponse::ok(r"bad\ntoken")])
            .await;
        let provider = oauth_provider(uc_url);

        let err = provider
            .get_headers()
            .await
            .expect_err("an unusable token must fail the mint");
        assert!(
            matches!(err, ZerobusError::InvalidUCTokenError(_)),
            "got {err:?}"
        );
        assert!(
            !err.is_retryable(),
            "an unusable token is a non-retryable error"
        );
    }
}

/// `DefaultTokenFactory::get_token_with_expiry`, the standalone token utility.
mod direct_token_tests {
    use super::*;
    use databricks_zerobus_ingest_sdk::schema::SchemaFetchOptions;
    use databricks_zerobus_ingest_sdk::{DefaultTokenFactory, OAuthToken};
    use std::time::SystemTime;

    async fn get_token(workspace_url: &str, table_name: &str) -> Result<OAuthToken, ZerobusError> {
        get_token_with(workspace_url, table_name, &SchemaFetchOptions::default()).await
    }

    async fn get_token_with(
        workspace_url: &str,
        table_name: &str,
        options: &SchemaFetchOptions,
    ) -> Result<OAuthToken, ZerobusError> {
        DefaultTokenFactory::get_token_with_expiry(
            workspace_url,
            table_name,
            CLIENT_ID,
            CLIENT_SECRET,
            WORKSPACE_ID,
            options,
        )
        .await
    }

    #[tokio::test]
    async fn returns_token_and_expiry() {
        setup_tracing();
        let (oauth, uc_url) = start_mock_oauth_server().await;
        oauth
            .set_responses(vec![MockTokenResponse::ok("token-1")])
            .await;

        let before = SystemTime::now();
        let token = get_token(&uc_url, TABLE_NAME).await.unwrap();
        let after = SystemTime::now();

        assert_eq!(token.access_token, "token-1");
        let expires_at = token.expires_at.expect("expires_in was reported");
        let ttl = Duration::from_secs(3600);
        assert!(expires_at >= before + ttl && expires_at <= after + ttl);
    }

    #[tokio::test]
    async fn missing_expires_in_yields_no_expiry() {
        setup_tracing();
        let (oauth, uc_url) = start_mock_oauth_server().await;
        oauth
            .set_responses(vec![MockTokenResponse::ok("token-1").with_expires_in(None)])
            .await;

        let token = get_token(&uc_url, TABLE_NAME).await.unwrap();

        assert_eq!(token.access_token, "token-1");
        assert_eq!(token.expires_at, None);
    }

    #[tokio::test]
    async fn every_call_mints() {
        setup_tracing();
        let (oauth, uc_url) = start_mock_oauth_server().await;
        oauth
            .set_responses(vec![
                MockTokenResponse::ok("token-1"),
                MockTokenResponse::ok("token-2"),
            ])
            .await;

        let first = get_token(&uc_url, TABLE_NAME).await.unwrap();
        let second = get_token(&uc_url, TABLE_NAME).await.unwrap();

        assert_eq!(first.access_token, "token-1");
        assert_eq!(second.access_token, "token-2");
        assert_eq!(oauth.mint_count(), 2);
    }

    #[tokio::test]
    async fn classifies_http_errors() {
        setup_tracing();
        let (oauth, uc_url) = start_mock_oauth_server().await;
        // Every reply carries a `Retry-After` header, so the classification is
        // seen to come from the status alone: only 408 and 429 pick the hint up.
        oauth
            .set_responses(vec![
                MockTokenResponse::error(400, "bad request").with_header("Retry-After", "1"),
                MockTokenResponse::error(401, "unauthorized").with_header("Retry-After", "1"),
                MockTokenResponse::error(408, "request timeout").with_header("Retry-After", "30"),
                MockTokenResponse::error(429, "too many requests").with_header("Retry-After", "30"),
                MockTokenResponse::error(503, "unavailable").with_header("Retry-After", "1"),
            ])
            .await;

        let client_err = get_token(&uc_url, TABLE_NAME).await.unwrap_err();
        assert!(
            matches!(client_err, ZerobusError::InvalidUCTokenError(_)),
            "got {client_err:?}"
        );
        assert!(!client_err.is_retryable());

        let auth_err = get_token(&uc_url, TABLE_NAME).await.unwrap_err();
        assert!(
            matches!(auth_err, ZerobusError::InvalidUCTokenError(_)),
            "got {auth_err:?}"
        );
        assert!(!auth_err.is_retryable());

        // A 408 must surface the hint without sleeping for it or reading the body.
        let started = Instant::now();
        let timeout_err = get_token(&uc_url, TABLE_NAME).await.unwrap_err();
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "a standalone 408 must return without waiting, took {:?}",
            started.elapsed()
        );
        assert_eq!(oauth.mint_count(), 3, "the 408 must make one request");
        match &timeout_err {
            ZerobusError::TokenTemporarilyUnavailable {
                status,
                retry_after,
                ..
            } => {
                assert_eq!(*status, 408);
                assert_eq!(*retry_after, Some(Duration::from_secs(30)));
            }
            other => panic!("expected TokenTemporarilyUnavailable, got {other:?}"),
        }
        assert!(timeout_err.is_retryable());

        let started = Instant::now();
        let throttled_err = get_token(&uc_url, TABLE_NAME).await.unwrap_err();
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "a standalone 429 must return without waiting, took {:?}",
            started.elapsed()
        );
        assert_eq!(oauth.mint_count(), 4, "the 429 must make one request");
        match &throttled_err {
            ZerobusError::TokenTemporarilyUnavailable {
                status,
                retry_after,
                ..
            } => {
                assert_eq!(*status, 429);
                assert_eq!(*retry_after, Some(Duration::from_secs(30)));
            }
            other => panic!("expected TokenTemporarilyUnavailable, got {other:?}"),
        }
        assert!(throttled_err.is_retryable());

        let server_err = get_token(&uc_url, TABLE_NAME).await.unwrap_err();
        assert!(
            matches!(server_err, ZerobusError::TokenFetchError(_)),
            "got {server_err:?}"
        );
        assert!(server_err.is_retryable());

        assert_eq!(
            oauth.mint_count(),
            5,
            "each classification must come from its own real HTTP response"
        );
    }

    #[tokio::test]
    async fn temporary_http_errors_without_retry_after_stay_retryable() {
        setup_tracing();
        let (oauth, uc_url) = start_mock_oauth_server().await;
        oauth
            .set_responses(vec![
                MockTokenResponse::error(408, "request timeout"),
                MockTokenResponse::error(429, "too many requests"),
            ])
            .await;

        for (index, status) in [408, 429].into_iter().enumerate() {
            let err = get_token(&uc_url, TABLE_NAME)
                .await
                .expect_err("a temporary HTTP error must fail the token mint");
            match &err {
                ZerobusError::TokenTemporarilyUnavailable {
                    status: actual,
                    retry_after,
                    ..
                } => {
                    assert_eq!(*actual, status);
                    assert_eq!(*retry_after, None);
                }
                other => panic!("expected TokenTemporarilyUnavailable, got {other:?}"),
            }
            assert!(err.is_retryable());
            assert_eq!(oauth.mint_count(), index + 1);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn unresponsive_endpoint_times_out_as_retryable() {
        setup_tracing();
        let (oauth, uc_url) = start_mock_oauth_server().await;
        oauth
            .set_responses(vec![MockTokenResponse::Hang, MockTokenResponse::Hang])
            .await;

        let started = tokio::time::Instant::now();
        let err = get_token(&uc_url, TABLE_NAME).await.unwrap_err();
        assert_eq!(started.elapsed().as_secs(), 30, "default timeout");
        assert!(
            matches!(err, ZerobusError::TokenFetchError(ref msg) if msg.contains("timed out")),
            "got {err:?}"
        );
        assert!(err.is_retryable());

        let started = tokio::time::Instant::now();
        let options = SchemaFetchOptions::default().with_timeout(Duration::from_secs(5));
        let err = get_token_with(&uc_url, TABLE_NAME, &options)
            .await
            .unwrap_err();
        assert_eq!(started.elapsed().as_secs(), 5, "custom timeout");
        assert!(err.is_retryable(), "got {err:?}");
    }

    #[tokio::test]
    async fn dropped_response_is_retryable() {
        setup_tracing();
        let (oauth, uc_url) = start_mock_oauth_server().await;
        oauth
            .set_responses(vec![MockTokenResponse::CloseWithoutResponse])
            .await;

        let err = get_token(&uc_url, TABLE_NAME).await.unwrap_err();

        assert!(
            matches!(err, ZerobusError::TokenFetchError(_)),
            "got {err:?}"
        );
        assert!(err.is_retryable());
    }

    #[tokio::test]
    async fn dropped_response_body_is_retryable() {
        setup_tracing();
        let (oauth, uc_url) = start_mock_oauth_server().await;
        oauth
            .set_responses(vec![MockTokenResponse::TruncatedBody])
            .await;

        let err = get_token(&uc_url, TABLE_NAME).await.unwrap_err();

        assert!(
            matches!(err, ZerobusError::TokenFetchError(_)),
            "got {err:?}"
        );
        assert!(err.is_retryable());
    }

    #[tokio::test(start_paused = true)]
    async fn throttled_response_with_stalled_body_returns_without_reading_it() {
        run_with_paused_time_watchdog_timeout(
            async {
                setup_tracing();
                let (oauth, uc_url) = start_mock_oauth_server().await;
                let body_stalled = Arc::new(tokio::sync::Notify::new());
                oauth
                    .set_responses(vec![MockTokenResponse::error(429, "unused")
                        .with_header("Retry-After", "1")
                        .with_stalled_body()
                        .signalling(&body_stalled)])
                    .await;
                let options = SchemaFetchOptions::default().with_timeout(Duration::from_secs(120));
                let fetch = get_token_with(&uc_url, TABLE_NAME, &options);
                let observe_stall = body_stalled.notified();
                // No virtual time is advanced and the body is never released, so
                // neither a body read nor the request timeout can satisfy this call.
                let (result, ()) = tokio::join!(fetch, observe_stall);
                let err = result.unwrap_err();
                match &err {
                    ZerobusError::TokenTemporarilyUnavailable {
                        status,
                        retry_after,
                        ..
                    } => {
                        assert_eq!(*status, 429);
                        assert_eq!(*retry_after, Some(Duration::from_secs(1)));
                    }
                    other => panic!("expected TokenTemporarilyUnavailable, got {other:?}"),
                }
                assert!(err.is_retryable());
                assert_eq!(oauth.mint_count(), 1);
            },
            Duration::from_secs(60),
        )
        .await;
    }

    #[tokio::test]
    async fn trailing_slash_in_workspace_url_is_accepted() {
        setup_tracing();
        let (oauth, uc_url) = start_mock_oauth_server().await;
        oauth
            .set_responses(vec![MockTokenResponse::ok("token-1")])
            .await;

        let token = get_token(&format!("{uc_url}/"), TABLE_NAME).await.unwrap();

        assert_eq!(token.access_token, "token-1");
    }

    #[tokio::test]
    async fn invalid_table_name_fails_without_a_request() {
        setup_tracing();
        let (oauth, uc_url) = start_mock_oauth_server().await;

        let err = get_token(&uc_url, "not-a-table").await.unwrap_err();

        assert!(
            matches!(err, ZerobusError::InvalidTableName(_)),
            "got {err:?}"
        );
        assert_eq!(oauth.mint_count(), 0);
    }

    #[tokio::test]
    async fn invalid_url_or_options_fail_without_a_request() {
        setup_tracing();
        let (oauth, uc_url) = start_mock_oauth_server().await;

        for url in ["http://example.com", "not a url"] {
            let err = get_token(url, TABLE_NAME).await.unwrap_err();
            assert!(
                matches!(err, ZerobusError::InvalidUCEndpointError(_)),
                "{url}: got {err:?}"
            );
            assert!(!err.is_retryable());
        }

        let zero_timeout = SchemaFetchOptions::default().with_timeout(Duration::ZERO);
        let err = get_token_with(&uc_url, TABLE_NAME, &zero_timeout)
            .await
            .unwrap_err();
        assert!(
            matches!(err, ZerobusError::InvalidArgument(_)),
            "got {err:?}"
        );
        assert_eq!(oauth.mint_count(), 0);
    }
}

/// The whole chain: SDK stream creation minting from mock UC and connecting to
/// the mock gRPC data plane.
mod stream_creation_tests {
    use super::*;

    /// Number of builds launched together in the concurrency tests. Bumping it
    /// stresses single-flight / backoff harder; the asserted mint counts do not
    /// depend on it (the per-key slot lock serializes the callers).
    const CONCURRENT_BUILDS: usize = 3;

    fn build_sdk(grpc_url: String, uc_url: String) -> ZerobusSdk {
        ZerobusSdk::builder()
            .endpoint(grpc_url)
            .unity_catalog_url(uc_url)
            .tls_config(Arc::new(NoTlsConfig))
            .build()
            .expect("SDK should build")
    }

    /// One `CreateStream` success for each of `count` streams.
    fn create_stream_responses(count: usize) -> Vec<MockResponse> {
        (0..count)
            .map(|i| MockResponse::CreateStream {
                stream_id: format!("s{i}"),
                delay_ms: 0,
            })
            .collect()
    }

    #[tokio::test]
    async fn shared_cache_reuses_token_across_streams() {
        setup_tracing();
        let (grpc, grpc_url) = start_mock_server().await.unwrap();
        let (oauth, uc_url) = start_mock_oauth_server().await;
        oauth
            .set_responses(vec![MockTokenResponse::ok("token-1")])
            .await;
        grpc.inject_responses(
            TABLE_NAME,
            vec![
                MockResponse::CreateStream {
                    stream_id: "s1".to_string(),
                    delay_ms: 0,
                },
                MockResponse::CreateStream {
                    stream_id: "s2".to_string(),
                    delay_ms: 0,
                },
            ],
        )
        .await;
        let sdk = build_sdk(grpc_url, uc_url);

        let first = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .oauth(CLIENT_ID, CLIENT_SECRET)
            .json()
            .recovery(false)
            .build()
            .await;
        assert!(first.is_ok(), "first stream: {:?}", first.err());

        let second = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .oauth(CLIENT_ID, CLIENT_SECRET)
            .json()
            .recovery(false)
            .build()
            .await;
        assert!(second.is_ok(), "second stream: {:?}", second.err());

        assert_eq!(
            oauth.mint_count(),
            1,
            "both streams from one SDK must share a single cached token"
        );
    }

    #[tokio::test]
    async fn auth_rejection_invalidates_and_remints() {
        setup_tracing();
        let (grpc, grpc_url) = start_mock_server().await.unwrap();
        let (oauth, uc_url) = start_mock_oauth_server().await;
        oauth
            .set_responses(vec![
                MockTokenResponse::ok("token-1"),
                MockTokenResponse::ok("token-2"),
            ])
            .await;
        // The server rejects the first attempt's credential and accepts the retry's.
        grpc.inject_responses(
            TABLE_NAME,
            vec![
                MockResponse::Error {
                    status: tonic::Status::unauthenticated("stale token"),
                    delay_ms: 0,
                },
                MockResponse::CreateStream {
                    stream_id: "s1".to_string(),
                    delay_ms: 0,
                },
            ],
        )
        .await;
        let sdk = build_sdk(grpc_url, uc_url);

        let stream = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .oauth(CLIENT_ID, CLIENT_SECRET)
            .json()
            .recovery(true)
            .recovery_retries(1)
            .recovery_backoff_ms(0)
            .build()
            .await;

        assert!(
            stream.is_ok(),
            "the one-shot auth retry should succeed: {:?}",
            stream.err()
        );
        assert_eq!(
            oauth.mint_count(),
            2,
            "the auth rejection must invalidate the token and re-mint on the retry"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn hung_refresh_falls_back_to_cached_token() {
        setup_tracing();
        let (grpc, grpc_url) = start_mock_server().await.unwrap();
        run_with_paused_time_watchdog_timeout(
            async {
                let (oauth, uc_url) = start_mock_oauth_server().await;
                let refresh_armed = Arc::new(tokio::sync::Notify::new());
                oauth
                    .set_responses(vec![
                        MockTokenResponse::ok("token-1").with_expires_in(Some("6")),
                        MockTokenResponse::Hang.signalling(&refresh_armed),
                    ])
                    .await;
                grpc.inject_responses(
                    TABLE_NAME,
                    vec![
                        MockResponse::CreateStream {
                            stream_id: "s1".to_string(),
                            delay_ms: 0,
                        },
                        MockResponse::CreateStream {
                            stream_id: "s2".to_string(),
                            delay_ms: 0,
                        },
                    ],
                )
                .await;
                let sdk = ZerobusSdk::builder()
                    .endpoint(grpc_url)
                    .unity_catalog_url(uc_url)
                    .tls_config(Arc::new(NoTlsConfig))
                    .build()
                    .unwrap();
                let first = sdk
                    .stream_builder()
                    .table(TABLE_NAME)
                    .oauth(CLIENT_ID, CLIENT_SECRET)
                    .json()
                    .recovery(false)
                    .build()
                    .await
                    .expect("first stream");
                assert_eq!(oauth.mint_count(), 1);
                tokio::time::advance(Duration::from_secs(4)).await;
                let build = sdk
                    .stream_builder()
                    .table(TABLE_NAME)
                    .oauth(CLIENT_ID, CLIENT_SECRET)
                    .json()
                    .recovery(false)
                    .recovery_timeout_ms(1000)
                    .build();
                tokio::pin!(build);
                let drive = async {
                    refresh_armed.notified().await;
                    tokio::time::advance(Duration::from_millis(499)).await;
                };
                tokio::select! {
                    _ = &mut build => panic!("hung refresh ended before its half-budget"),
                    () = drive => {}
                }
                assert!(futures::poll!(&mut build).is_pending());
                tokio::time::advance(Duration::from_millis(2)).await;
                let second = build
                    .await
                    .expect("the half-budget must leave time for cached-token stream creation");
                assert_eq!(oauth.mint_count(), 2);
                let headers = grpc.get_auth_headers().await;
                assert_eq!(headers.len(), 2);
                assert!(headers
                    .iter()
                    .all(|h| h.authorization.as_deref() == Some("Bearer token-1")));
                assert_eq!(grpc.get_create_requests().await.len(), 2);
                drop((first, second));
            },
            Duration::from_secs(60),
        )
        .await;
    }

    #[tokio::test]
    async fn retryable_token_error_is_retried_then_succeeds() {
        setup_tracing();
        let (grpc, grpc_url) = start_mock_server().await.unwrap();
        let (oauth, uc_url) = start_mock_oauth_server().await;
        // The first mint hits a 5xx (retryable); the retry mints successfully.
        oauth
            .set_responses(vec![
                MockTokenResponse::error(503, "token endpoint unavailable"),
                MockTokenResponse::ok("token-1"),
            ])
            .await;
        grpc.inject_responses(
            TABLE_NAME,
            vec![MockResponse::CreateStream {
                stream_id: "s1".to_string(),
                delay_ms: 0,
            }],
        )
        .await;
        let sdk = build_sdk(grpc_url, uc_url);

        let stream = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .oauth(CLIENT_ID, CLIENT_SECRET)
            .json()
            .recovery(true)
            .recovery_retries(1)
            .recovery_backoff_ms(0)
            .build()
            .await;

        assert!(
            stream.is_ok(),
            "a retryable token error should be retried into a successful mint: {:?}",
            stream.err()
        );
        assert_eq!(
            oauth.mint_count(),
            2,
            "the failed mint and its retry are both hits on the endpoint"
        );
    }

    // Real (not virtual) time: the Retry-After wait is measured across a real
    // mint, and a paused clock would fire the stream-creation timeout before
    // the real mint could complete.
    #[tokio::test]
    async fn throttled_token_error_is_retried_after_the_server_hint() {
        setup_tracing();
        let (grpc, grpc_url) = start_mock_server().await.unwrap();
        let (oauth, uc_url) = start_mock_oauth_server().await;
        // The first mint is throttled with a 1s `Retry-After`; the retry mints
        // successfully. An explicit `create_retries(1)` budgets exactly one
        // retry, even with recovery off.
        oauth
            .set_responses(vec![
                MockTokenResponse::error(429, "too many requests").with_header("Retry-After", "1"),
                MockTokenResponse::ok("token-1"),
            ])
            .await;
        grpc.inject_responses(
            TABLE_NAME,
            vec![MockResponse::CreateStream {
                stream_id: "s1".to_string(),
                delay_ms: 0,
            }],
        )
        .await;
        let sdk = build_sdk(grpc_url, uc_url);

        let stream = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .oauth(CLIENT_ID, CLIENT_SECRET)
            .json()
            .recovery(false)
            .create_retries(1)
            .recovery_backoff_ms(100)
            .build()
            .await;

        assert!(
            stream.is_ok(),
            "the throttled mint should be retried into a successful one: {:?}",
            stream.err()
        );
        assert_eq!(
            oauth.mint_count(),
            2,
            "the throttled mint and its retry are both hits on the endpoint"
        );
        let requests = oauth.requests().await;
        let gap = requests[1]
            .received_at
            .duration_since(requests[0].received_at);
        // The retry must wait at least the server's 1s hint: a 100ms base
        // alone would gap in well under 1s. The 5s upper bound only guards
        // against a wrong unit, which would make the test crawl.
        assert!(
            gap >= Duration::from_secs(1) && gap < Duration::from_secs(5),
            "the retry must wait the 1s Retry-After hint, waited {gap:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn throttled_token_error_without_retries_fails_immediately() {
        setup_tracing();
        let (grpc, grpc_url) = start_mock_server().await.unwrap();
        run_with_paused_time_watchdog_timeout(
            async {
                let (oauth, uc_url) = start_mock_oauth_server().await;
                oauth
                    .set_responses(vec![MockTokenResponse::error(429, "too many requests")
                        .with_header("Retry-After", "1")])
                    .await;
                let sdk = build_sdk(grpc_url, uc_url);

                // Time stays frozen while the real mint completes, so waiting
                // for Retry-After with no retry budget cannot finish this build.
                let err = sdk
                    .stream_builder()
                    .table(TABLE_NAME)
                    .oauth(CLIENT_ID, CLIENT_SECRET)
                    .json()
                    .recovery(false)
                    .create_retries(0)
                    .recovery_backoff_ms(100)
                    .build()
                    .await
                    .err()
                    .expect("a throttled mint with no retry budget must fail stream creation");

                match &err {
                    ZerobusError::TokenTemporarilyUnavailable {
                        status,
                        retry_after,
                        ..
                    } => {
                        assert_eq!(*status, 429);
                        assert_eq!(*retry_after, Some(Duration::from_secs(1)));
                    }
                    other => panic!("expected TokenTemporarilyUnavailable, got {other:?}"),
                }
                assert!(err.is_retryable());
                assert_eq!(
                    oauth.mint_count(),
                    1,
                    "a zero retry budget allows only one mint"
                );
                assert!(grpc.get_create_requests().await.is_empty());
            },
            Duration::from_secs(60),
        )
        .await;
    }

    #[tokio::test]
    async fn non_retryable_token_error_fails_without_retry() {
        setup_tracing();
        // The mint fails before any connection is attempted, so the gRPC endpoint is
        // never contacted and needs no scripted response (the server is kept only to
        // give the SDK a valid endpoint).
        let (_grpc, grpc_url) = start_mock_server().await.unwrap();
        let (oauth, uc_url) = start_mock_oauth_server().await;
        // A 4xx (bad credentials) is non-retryable and is not a server auth
        // rejection, so the retry loop must not re-mint even with a budget.
        oauth
            .set_responses(vec![MockTokenResponse::error(401, "invalid_client")])
            .await;
        let sdk = build_sdk(grpc_url, uc_url);

        let stream = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .oauth(CLIENT_ID, CLIENT_SECRET)
            .json()
            .recovery(true)
            .recovery_retries(3)
            .recovery_backoff_ms(0)
            .build()
            .await;

        let err = stream
            .err()
            .expect("a 4xx mint error must fail stream creation");
        assert!(
            matches!(err, ZerobusError::InvalidUCTokenError(_)),
            "got {err:?}"
        );
        assert_eq!(
            oauth.mint_count(),
            1,
            "a non-retryable token error must not be retried"
        );
    }

    // Real (not virtual) time: the recovery wait spans a real mint, so a
    // paused clock would fire the recovery timeout before it could complete.
    #[tokio::test]
    async fn grpc_recovery_retries_wait_the_token_retry_after_hint() {
        setup_tracing();
        let (grpc, grpc_url) = start_mock_server().await.unwrap();
        let (oauth, uc_url) = start_mock_oauth_server().await;
        // The cache is off, so every open mints: mint 1 opens the stream,
        // mint 2 hits the throttled reply during recovery, mint 3 succeeds.
        // The live stream fails with a retryable status, so recovery reconnects
        // (a live auth rejection would end the stream instead), and the
        // reconnected stream acks the replayed records.
        oauth
            .set_responses(vec![
                MockTokenResponse::ok("token-1"),
                MockTokenResponse::error(429, "too many requests").with_header("Retry-After", "1"),
                MockTokenResponse::ok("token-2"),
            ])
            .await;
        grpc.inject_responses(
            TABLE_NAME,
            vec![
                MockResponse::CreateStream {
                    stream_id: "s1".to_string(),
                    delay_ms: 0,
                },
                MockResponse::Error {
                    status: tonic::Status::unavailable("Temporary network issue"),
                    delay_ms: 0,
                },
                MockResponse::CreateStream {
                    stream_id: "s2".to_string(),
                    delay_ms: 0,
                },
                MockResponse::RecordAck {
                    ack_up_to_offset: 4,
                    delay_ms: 0,
                },
            ],
        )
        .await;
        let sdk = ZerobusSdk::builder()
            .endpoint(grpc_url)
            .unity_catalog_url(uc_url)
            .tls_config(Arc::new(NoTlsConfig))
            .token_cache_enabled(false)
            .build()
            .expect("SDK should build");

        let stream = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .oauth(CLIENT_ID, CLIENT_SECRET)
            .json()
            .recovery(true)
            // gRPC recovery makes `recovery_retries + 1` attempts, so one retry
            // covers the throttled mint and the successful one.
            .recovery_retries(1)
            .recovery_backoff_ms(100)
            .recovery_timeout_ms(5000)
            .build()
            .await
            .expect("initial stream creation should succeed");

        for i in 0..5 {
            let payload = format!(r#"{{"id": {i}, "name": "record-{i}"}}"#);
            stream
                .ingest_record_offset(payload)
                .await
                .expect("ingest should queue the record");
        }
        stream
            .flush()
            .await
            .expect("the recovered stream should ack the replayed records on flush");

        assert_eq!(
            oauth.mint_count(),
            3,
            "the initial mint, the throttled recovery mint, and its retry are all hits"
        );
        let requests = oauth.requests().await;
        let gap = requests[2]
            .received_at
            .duration_since(requests[1].received_at);
        // The recovery retry must wait at least the server's 1s hint: a 100ms
        // base alone would gap in well under 1s. The 5s upper bound only
        // guards against a wrong unit, which would make the test crawl.
        assert!(
            gap >= Duration::from_secs(1) && gap < Duration::from_secs(5),
            "the recovery retry must wait the 1s Retry-After hint, waited {gap:?}"
        );
    }

    #[tokio::test]
    async fn concurrent_stream_creation_mints_once() {
        setup_tracing();
        let (grpc, grpc_url) = start_mock_server().await.unwrap();
        let (oauth, uc_url) = start_mock_oauth_server().await;
        // One token available; the concurrent creations must share it via
        // single-flight rather than each minting one.
        oauth
            .set_responses(vec![MockTokenResponse::ok("token-1")])
            .await;
        grpc.inject_responses(TABLE_NAME, create_stream_responses(CONCURRENT_BUILDS))
            .await;
        let sdk = build_sdk(grpc_url, uc_url);

        // Builds polled together on one task: whichever reaches the per-key slot
        // first mints; the others wait on it and reuse the result.
        let builds: Vec<_> = (0..CONCURRENT_BUILDS)
            .map(|_| {
                sdk.stream_builder()
                    .table(TABLE_NAME)
                    .oauth(CLIENT_ID, CLIENT_SECRET)
                    .json()
                    .recovery(false)
                    .build()
            })
            .collect();
        let results = join_all(builds).await;

        for (i, result) in results.iter().enumerate() {
            assert!(
                result.is_ok(),
                "concurrent stream {i}: {:?}",
                result.as_ref().err()
            );
        }
        assert_eq!(
            oauth.mint_count(),
            1,
            "concurrent creations must single-flight into one mint"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn refresh_backoff_suppresses_a_concurrent_mint_stampede() {
        setup_tracing();
        let (grpc, grpc_url) = start_mock_server().await.unwrap();
        run_with_paused_time_watchdog_timeout(
            async {
                let (oauth, uc_url) = start_mock_oauth_server().await;
                oauth
                    .set_responses(vec![
                        MockTokenResponse::ok("token-1").with_expires_in(Some("6")),
                        MockTokenResponse::error(503, "token endpoint down"),
                    ])
                    .await;
                grpc.inject_responses(TABLE_NAME, create_stream_responses(1 + CONCURRENT_BUILDS))
                    .await;
                let sdk = build_sdk(grpc_url, uc_url);
                let seed = sdk
                    .stream_builder()
                    .table(TABLE_NAME)
                    .oauth(CLIENT_ID, CLIENT_SECRET)
                    .json()
                    .recovery(false)
                    .build()
                    .await
                    .expect("seed stream");
                assert_eq!(oauth.mint_count(), 1);
                tokio::time::advance(Duration::from_secs(4)).await;

                // Keep the whole burst inside the fallback's refresh backoff
                // and the seed token's remaining 2s of validity.
                let builds: Vec<_> = (0..CONCURRENT_BUILDS)
                    .map(|_| {
                        sdk.stream_builder()
                            .table(TABLE_NAME)
                            .oauth(CLIENT_ID, CLIENT_SECRET)
                            .json()
                            .recovery(false)
                            .build()
                    })
                    .collect();
                let results = join_all(builds).await;
                for (index, result) in results.iter().enumerate() {
                    assert!(
                        result.is_ok(),
                        "burst stream {index}: {:?}",
                        result.as_ref().err()
                    );
                }
                assert_eq!(
                    oauth.mint_count(),
                    2,
                    "refresh backoff must suppress the burst"
                );
                let headers = grpc.get_auth_headers().await;
                assert_eq!(headers.len(), 1 + CONCURRENT_BUILDS);
                assert!(headers
                    .iter()
                    .all(|h| h.authorization.as_deref() == Some("Bearer token-1")));
                assert_eq!(
                    grpc.get_create_requests().await.len(),
                    1 + CONCURRENT_BUILDS
                );
                drop((seed, results));
            },
            Duration::from_secs(60),
        )
        .await;
    }

    #[tokio::test]
    async fn repeated_auth_rejection_stops_after_one_remint() {
        setup_tracing();
        let (grpc, grpc_url) = start_mock_server().await.unwrap();
        let (oauth, uc_url) = start_mock_oauth_server().await;
        // Every minted token is rejected. The initial-setup auth retry is one-shot,
        // so the second rejection fails the build rather than re-minting again: the
        // two scripted tokens are the initial mint and its single retry, and the two
        // rejections are all the server ever sends.
        oauth
            .set_responses(vec![
                MockTokenResponse::ok("token-1"),
                MockTokenResponse::ok("token-2"),
            ])
            .await;
        grpc.inject_responses(
            TABLE_NAME,
            vec![
                MockResponse::Error {
                    status: tonic::Status::unauthenticated("stale token"),
                    delay_ms: 0,
                },
                MockResponse::Error {
                    status: tonic::Status::unauthenticated("stale token"),
                    delay_ms: 0,
                },
            ],
        )
        .await;
        let sdk = build_sdk(grpc_url, uc_url);

        // recovery_retries(3) leaves plenty of generic retry budget; the one-shot
        // auth cap — not the budget — is what must stop the retries.
        let stream = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .oauth(CLIENT_ID, CLIENT_SECRET)
            .json()
            .recovery(true)
            .recovery_retries(3)
            .recovery_backoff_ms(0)
            .build()
            .await;

        let err = stream
            .err()
            .expect("repeated auth rejection must fail stream creation");
        assert!(
            !err.is_retryable(),
            "the surfaced auth rejection is non-retryable: {err:?}"
        );
        assert_eq!(
            oauth.mint_count(),
            2,
            "one-shot auth retry: the initial mint plus exactly one re-mint, then it gives up"
        );
    }

    #[tokio::test]
    async fn rejected_cached_token_forces_next_stream_to_remint() {
        setup_tracing();
        let (grpc, grpc_url) = start_mock_server().await.unwrap();
        let (oauth, uc_url) = start_mock_oauth_server().await;
        oauth
            .set_responses(vec![
                MockTokenResponse::ok("token-1"),
                MockTokenResponse::ok("token-2"),
            ])
            .await;
        // Stream 1 succeeds; stream 2 (reusing the cached token) is rejected as if
        // the token were revoked mid-lifetime; stream 3 succeeds with a fresh token.
        grpc.inject_responses(
            TABLE_NAME,
            vec![
                MockResponse::CreateStream {
                    stream_id: "s1".to_string(),
                    delay_ms: 0,
                },
                MockResponse::Error {
                    status: tonic::Status::unauthenticated("token revoked"),
                    delay_ms: 0,
                },
                MockResponse::CreateStream {
                    stream_id: "s3".to_string(),
                    delay_ms: 0,
                },
            ],
        )
        .await;
        let sdk = build_sdk(grpc_url, uc_url);

        // 1) A successful create mints and caches token-1.
        let first = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .oauth(CLIENT_ID, CLIENT_SECRET)
            .json()
            .recovery(false)
            .build()
            .await;
        assert!(first.is_ok(), "first stream: {:?}", first.err());
        assert_eq!(oauth.mint_count(), 1);

        // 2) The next create reuses the cached token (no mint), but the server
        //    rejects it, so the connection invalidates the shared cache. With
        //    recovery off the stream fails without retrying. `mint_count` staying at
        //    1 is what proves this stream reused the cached token rather than minting.
        let second = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .oauth(CLIENT_ID, CLIENT_SECRET)
            .json()
            .recovery(false)
            .build()
            .await;
        let err = second.err().expect("the rejected stream must fail");
        assert!(
            !err.is_retryable(),
            "auth rejection is non-retryable: {err:?}"
        );
        assert_eq!(
            oauth.mint_count(),
            1,
            "stream 2 must reuse the cached token, not mint a new one"
        );

        // 3) Because the reused token was invalidated, the next create must re-mint.
        let third = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .oauth(CLIENT_ID, CLIENT_SECRET)
            .json()
            .recovery(false)
            .build()
            .await;
        assert!(
            third.is_ok(),
            "third stream should re-mint and succeed: {:?}",
            third.err()
        );
        assert_eq!(
            oauth.mint_count(),
            2,
            "the rejection of the reused cached token must force the next stream to re-mint"
        );
    }

    #[tokio::test]
    async fn rejection_is_scoped_to_its_table() {
        setup_tracing();
        let (grpc, grpc_url) = start_mock_server().await.unwrap();
        let (oauth, uc_url) = start_mock_oauth_server().await;
        // Two tables share one SDK cache (distinct keys). A rejection on table A must
        // invalidate only A's entry, leaving table B's cached token intact.
        oauth
            .set_responses(vec![
                MockTokenResponse::ok("token-a"),
                MockTokenResponse::ok("token-b"),
            ])
            .await;
        grpc.inject_responses(
            TABLE_NAME,
            vec![
                MockResponse::CreateStream {
                    stream_id: "a1".to_string(),
                    delay_ms: 0,
                },
                MockResponse::Error {
                    status: tonic::Status::unauthenticated("token revoked"),
                    delay_ms: 0,
                },
            ],
        )
        .await;
        grpc.inject_responses(
            OTHER_TABLE,
            vec![
                MockResponse::CreateStream {
                    stream_id: "b1".to_string(),
                    delay_ms: 0,
                },
                MockResponse::CreateStream {
                    stream_id: "b2".to_string(),
                    delay_ms: 0,
                },
            ],
        )
        .await;
        let sdk = build_sdk(grpc_url, uc_url);

        // Seed one cached token per table.
        let a1 = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .oauth(CLIENT_ID, CLIENT_SECRET)
            .json()
            .recovery(false)
            .build()
            .await;
        assert!(a1.is_ok(), "table A stream 1: {:?}", a1.err());
        let b1 = sdk
            .stream_builder()
            .table(OTHER_TABLE)
            .oauth(CLIENT_ID, CLIENT_SECRET)
            .json()
            .recovery(false)
            .build()
            .await;
        assert!(b1.is_ok(), "table B stream 1: {:?}", b1.err());
        assert_eq!(oauth.mint_count(), 2, "one mint per table");

        // A stream on table A reuses A's cached token, is rejected, and invalidates
        // only A's cache entry.
        let a2 = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .oauth(CLIENT_ID, CLIENT_SECRET)
            .json()
            .recovery(false)
            .build()
            .await;
        assert!(a2.is_err(), "table A stream 2 must be rejected");

        // Table B's cached token must be untouched, so a later B stream reuses it.
        let b2 = sdk
            .stream_builder()
            .table(OTHER_TABLE)
            .oauth(CLIENT_ID, CLIENT_SECRET)
            .json()
            .recovery(false)
            .build()
            .await;
        assert!(
            b2.is_ok(),
            "table B stream 2 should reuse B's cached token: {:?}",
            b2.err()
        );
        assert_eq!(
            oauth.mint_count(),
            2,
            "table B must not re-mint: a rejection on table A is scoped to A's cache entry"
        );
    }
}

/// Arrow Flight recovery has its own retry loop, so a throttled mint during
/// recovery is checked on an Arrow stream (`arrow/supervisor.rs` computes the
/// reconnect wait from the error's server hint itself).
mod arrow_recovery_token_tests {
    use std::sync::Arc;
    use std::time::Duration;

    use tonic::Status;

    use databricks_zerobus_ingest_sdk::{NoTlsConfig, ZerobusSdk};

    use crate::mock_oauth::{start_mock_oauth_server, MockTokenResponse};
    use crate::scripted::{start_mock_flight_server, MockFlightResponse};
    use crate::utils::{create_test_arrow_schema, create_test_record_batch, setup_tracing};
    use crate::{CLIENT_ID, CLIENT_SECRET, TABLE_NAME};

    // Real (not virtual) time: the recovery wait spans a real mint, so a
    // paused clock would fire the recovery timeout before it could complete.
    #[tokio::test]
    async fn arrow_recovery_retries_wait_the_token_retry_after_hint() {
        setup_tracing();
        let (mock_server, server_url) = start_mock_flight_server().await.unwrap();
        let (oauth, uc_url) = start_mock_oauth_server().await;
        // The cache is off, so every connection mints: mint 1 opens conn1,
        // whose live send fails; mint 2 hits the throttled reply on the first
        // reconnect; mint 3 succeeds, and the unscripted connection accepts
        // the setup and replays the batch.
        oauth
            .set_responses(vec![
                MockTokenResponse::ok("token-1"),
                MockTokenResponse::error(429, "too many requests").with_header("Retry-After", "1"),
                MockTokenResponse::ok("token-2"),
            ])
            .await;
        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![MockFlightResponse::Error {
                    status: Status::unavailable("Connection lost"),
                    delay_ms: 0,
                }],
            )
            .await;

        let sdk = ZerobusSdk::builder()
            .endpoint(server_url)
            .unity_catalog_url(uc_url)
            .tls_config(Arc::new(NoTlsConfig))
            .token_cache_enabled(false)
            .build()
            .expect("SDK should build");

        let schema = create_test_arrow_schema();
        // Arrow recovery counts every reconnect, so two retries cover the
        // throttled reconnect and the successful one.
        let stream = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .oauth(CLIENT_ID, CLIENT_SECRET)
            .arrow(schema.clone())
            .recovery(true)
            .recovery_retries(2)
            .recovery_backoff_ms(100)
            .flush_timeout_ms(10000)
            .build_arrow()
            .await
            .expect("initial stream creation should succeed");

        let batch = create_test_record_batch(schema, vec![1], vec![Some("a")]);
        stream
            .ingest_batch(batch)
            .await
            .expect("ingest should queue the batch");
        stream
            .flush()
            .await
            .expect("the recovered stream should ack the replayed batch on flush");

        assert_eq!(
            oauth.mint_count(),
            3,
            "the initial mint, the throttled reconnect mint, and its retry are all hits"
        );
        let requests = oauth.requests().await;
        let gap = requests[2]
            .received_at
            .duration_since(requests[1].received_at);
        // The reconnect retry must wait at least the server's 1s hint: a 100ms
        // base alone would gap in well under 1s. The 5s upper bound only
        // guards against a wrong unit, which would make the test crawl.
        assert!(
            gap >= Duration::from_secs(1) && gap < Duration::from_secs(5),
            "the recovery retry must wait the 1s Retry-After hint, waited {gap:?}"
        );
    }
}

/// The SDK-level token cache settings through the C ABI builder
/// (`zerobus_sdk_builder_token_cache_enabled` and
/// `zerobus_sdk_builder_token_refresh_buffer_ms`).
///
/// The FFI blocks on its own tokio runtime, so these are plain `#[test]`
/// functions; the mock servers run on a separate runtime owned by each test
/// (same shape as `persistent_ffi_tests`).
mod ffi_builder_token_cache_tests {
    use super::*;
    use mock_oauth::MockOAuthServer;
    use std::ffi::{CStr, CString};
    use std::ptr;
    use tokio::runtime::Runtime;
    use zerobus_ffi::{
        zerobus_sdk_builder_build, zerobus_sdk_builder_disable_tls, zerobus_sdk_builder_endpoint,
        zerobus_sdk_builder_new, zerobus_sdk_builder_token_cache_enabled,
        zerobus_sdk_builder_token_refresh_buffer_ms, zerobus_sdk_builder_unity_catalog_url,
        zerobus_sdk_create_stream, zerobus_sdk_free, zerobus_stream_close, zerobus_stream_free,
        CResult,
    };
    use zerobus_test_support::grpc::MockZerobusServer;

    fn new_result() -> CResult {
        CResult {
            struct_size: std::mem::size_of::<CResult>(),
            error_code: 0,
            grpc_code: -1,
            success: true,
            error_message: ptr::null_mut(),
            is_retryable: false,
        }
    }

    /// Takes and frees the error message in `result`, if one is set.
    fn take_error(result: &mut CResult) -> Option<String> {
        if result.error_message.is_null() {
            return None;
        }
        let message = unsafe { CStr::from_ptr(result.error_message) }
            .to_string_lossy()
            .into_owned();
        zerobus_ffi::zerobus_free_error_message(result.error_message);
        result.error_message = ptr::null_mut();
        Some(message)
    }

    /// One C-ABI SDK with its own mock OAuth endpoint and mock gRPC server.
    /// The runtime owns the servers and must outlive them, so it lives here.
    struct FfiEnv {
        rt: Runtime,
        oauth: MockOAuthServer,
        // Kept only so the mock gRPC server lives as long as the SDK.
        _grpc: MockZerobusServer,
        sdk: *mut zerobus_ffi::CZerobusSdk,
    }

    impl FfiEnv {
        /// `configure` runs on the C builder just before `build`.
        fn new(configure: impl FnOnce(*mut zerobus_ffi::CZerobusSdkBuilder)) -> Self {
            let rt = Runtime::new().expect("mock runtime");
            let (oauth, uc_url) = rt.block_on(start_mock_oauth_server());
            let (grpc, grpc_url) = rt
                .block_on(start_mock_server())
                .expect("start mock gRPC server");
            let endpoint = CString::new(grpc_url).unwrap();
            let workspace = CString::new(uc_url).unwrap();
            let builder = zerobus_sdk_builder_new();
            zerobus_sdk_builder_endpoint(builder, endpoint.as_ptr());
            zerobus_sdk_builder_unity_catalog_url(builder, workspace.as_ptr());
            zerobus_sdk_builder_disable_tls(builder);
            configure(builder);
            let mut result = new_result();
            let sdk = zerobus_sdk_builder_build(builder, &mut result);
            assert!(
                !sdk.is_null(),
                "SDK build failed: {:?}",
                take_error(&mut result)
            );
            Self {
                rt,
                oauth,
                _grpc: grpc,
                sdk,
            }
        }

        fn set_token_responses(&self, responses: Vec<MockTokenResponse>) {
            self.rt.block_on(self.oauth.set_responses(responses));
        }

        /// Creates a JSON stream with OAuth auth; asserts success. A failed
        /// create also mints a token, so the mint counts need this check.
        fn create_json_stream(&self) -> *mut zerobus_ffi::CZerobusStream {
            let mut result = new_result();
            result.success = false;
            let table = CString::new(TABLE_NAME).unwrap();
            let client_id = CString::new(CLIENT_ID).unwrap();
            let client_secret = CString::new(CLIENT_SECRET).unwrap();
            let mut options = crate::utils::ffi_default_config();
            options.record_type = 2; // JSON
            options.recovery = false;
            let stream = zerobus_sdk_create_stream(
                self.sdk,
                table.as_ptr(),
                ptr::null(),
                0,
                client_id.as_ptr(),
                client_secret.as_ptr(),
                &options,
                &mut result,
            );
            assert!(
                result.success && !stream.is_null(),
                "stream create failed: {:?}",
                take_error(&mut result)
            );
            stream
        }

        /// Closes and frees the given streams, then frees the SDK.
        fn teardown(&self, streams: &[*mut zerobus_ffi::CZerobusStream], result: &mut CResult) {
            for &stream in streams {
                assert!(
                    zerobus_stream_close(stream, result),
                    "stream close failed: {:?}",
                    take_error(result)
                );
                zerobus_stream_free(stream);
            }
            zerobus_sdk_free(self.sdk);
        }
    }

    #[test]
    fn ffi_token_cache_enabled_decides_token_reuse_across_creates() {
        setup_tracing();
        for cache_enabled in [true, false] {
            let env = FfiEnv::new(|builder| {
                zerobus_sdk_builder_token_cache_enabled(builder, cache_enabled);
            });
            env.set_token_responses(vec![
                MockTokenResponse::ok("token-1"),
                MockTokenResponse::ok("token-2"),
            ]);

            let first = env.create_json_stream();
            let second = env.create_json_stream();

            let expected_mints = if cache_enabled { 1 } else { 2 };
            assert_eq!(
                env.oauth.mint_count(),
                expected_mints,
                "with the cache disabled every create must mint; enabled, both creates share one cached token"
            );

            let mut result = new_result();
            env.teardown(&[first, second], &mut result);
        }
    }

    #[test]
    fn ffi_token_refresh_buffer_is_read_in_milliseconds() {
        setup_tracing();
        // SDK A keeps the default refresh buffer; SDK B sets 1000 ms.
        let env_a = FfiEnv::new(|_| {});
        let env_b = FfiEnv::new(|builder| {
            zerobus_sdk_builder_token_refresh_buffer_ms(builder, 1000);
        });
        for env in [&env_a, &env_b] {
            // 5 s token lifetime: the refresh lead is capped at ttl/2 = 2.5 s.
            env.set_token_responses(vec![
                MockTokenResponse::ok("token-1").with_expires_in(Some("5")),
                MockTokenResponse::ok("token-2").with_expires_in(Some("5")),
            ]);
        }

        let a_first = env_a.create_json_stream();
        let b_first = env_b.create_json_stream();
        // The one fixed sleep allowed here: it is the time the 5 s tokens age
        // before the second create. Afterwards a token's remaining life
        // (~2.4 s) is below A's default lead of min(300 s, 2.5 s) = 2.5 s but
        // above B's 1000 ms lead, so A must re-mint and B must serve from
        // cache. A seconds misread of the buffer would give B a 2.5 s lead and
        // a second mint, failing the assertion below.
        std::thread::sleep(Duration::from_millis(2600));
        // B first: it is the case with the smaller time margin.
        let b_second = env_b.create_json_stream();
        let a_second = env_a.create_json_stream();

        assert_eq!(
            env_a.oauth.mint_count(),
            2,
            "the default lead exceeds the token's remaining life, so A re-mints"
        );
        assert_eq!(
            env_b.oauth.mint_count(),
            1,
            "a 1000 ms lead is below the remaining life, so B serves the cached token"
        );

        let mut result = new_result();
        env_a.teardown(&[a_first, a_second], &mut result);
        env_b.teardown(&[b_first, b_second], &mut result);
    }
}

/// `CStreamAuth` and the auth-based stream creates through the C ABI.
///
/// The FFI blocks on its own tokio runtime, so these are plain `#[test]`
/// functions; the mock servers run on a separate runtime owned by each test
/// (same shape as `persistent_ffi_tests`).
mod ffi_stream_auth_tests {
    use super::*;
    use mock_oauth::MockOAuthServer;
    use std::ffi::{c_void, CStr, CString};
    use std::os::raw::c_char;
    use std::ptr;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::runtime::Runtime;
    use zerobus_ffi::{
        zerobus_alloc_cstring, zerobus_alloc_header_array, zerobus_sdk_create_stream_with_auth,
        zerobus_sdk_create_stream_with_auth_async, CHeader, CHeaders, CIdpToken, CStreamAuth,
        CStreamAuthKind as Kind, CZerobusStream,
    };
    use zerobus_ffi::{
        zerobus_persistent_stream_close, zerobus_persistent_stream_free, zerobus_sdk_builder_build,
        zerobus_sdk_builder_disable_tls, zerobus_sdk_builder_endpoint, zerobus_sdk_builder_new,
        zerobus_sdk_builder_unity_catalog_url, zerobus_sdk_create_persistent_stream_with_auth,
        zerobus_sdk_free, zerobus_stream_close, zerobus_stream_free, CResult,
        ZEROBUS_RECORD_TYPE_JSON,
    };
    use zerobus_test_support::grpc::MockZerobusServer;

    fn new_result() -> CResult {
        CResult {
            struct_size: std::mem::size_of::<CResult>(),
            error_code: 0,
            grpc_code: -1,
            success: true,
            error_message: ptr::null_mut(),
            is_retryable: false,
        }
    }

    /// Takes and frees the error message in `result`, if one is set.
    fn take_error(result: &mut CResult) -> Option<String> {
        if result.error_message.is_null() {
            return None;
        }
        let message = unsafe { CStr::from_ptr(result.error_message) }
            .to_string_lossy()
            .into_owned();
        zerobus_ffi::zerobus_free_error_message(result.error_message);
        result.error_message = ptr::null_mut();
        Some(message)
    }

    /// One C-ABI SDK with its own mock OAuth endpoint and mock gRPC server.
    /// The runtime owns the servers and must outlive them, so it lives here.
    struct FfiEnv {
        rt: Runtime,
        oauth: MockOAuthServer,
        // The mock gRPC server; it must live as long as the SDK.
        grpc: MockZerobusServer,
        sdk: *mut zerobus_ffi::CZerobusSdk,
    }

    impl FfiEnv {
        fn new() -> Self {
            let rt = Runtime::new().expect("mock runtime");
            let (oauth, uc_url) = rt.block_on(start_mock_oauth_server());
            let (grpc, grpc_url) = rt
                .block_on(start_mock_server())
                .expect("start mock gRPC server");
            let endpoint = CString::new(grpc_url).unwrap();
            let workspace = CString::new(uc_url).unwrap();
            let builder = zerobus_sdk_builder_new();
            zerobus_sdk_builder_endpoint(builder, endpoint.as_ptr());
            zerobus_sdk_builder_unity_catalog_url(builder, workspace.as_ptr());
            zerobus_sdk_builder_disable_tls(builder);
            let mut result = new_result();
            let sdk = zerobus_sdk_builder_build(builder, &mut result);
            assert!(
                !sdk.is_null(),
                "SDK build failed: {:?}",
                take_error(&mut result)
            );
            Self {
                rt,
                oauth,
                grpc,
                sdk,
            }
        }

        fn set_token_responses(&self, responses: Vec<MockTokenResponse>) {
            self.rt.block_on(self.oauth.set_responses(responses));
        }

        /// Closes and frees the given streams, then frees the SDK.
        fn teardown(&self, streams: &[*mut zerobus_ffi::CZerobusStream], result: &mut CResult) {
            for &stream in streams {
                assert!(
                    zerobus_stream_close(stream, result),
                    "stream close failed: {:?}",
                    take_error(result)
                );
                zerobus_stream_free(stream);
            }
            zerobus_sdk_free(self.sdk);
        }
    }

    fn stream_with_gated_ack(
        env: &FfiEnv,
        flush_timeout_ms: u64,
    ) -> (
        *mut CZerobusStream,
        Arc<zerobus_test_support::grpc::MockResponseGate>,
    ) {
        let gate = Arc::new(zerobus_test_support::grpc::MockResponseGate::new());
        env.rt.block_on(env.grpc.inject_responses(
            TABLE_NAME,
            vec![
                MockResponse::CreateStream {
                    stream_id: "close-free".into(),
                    delay_ms: 0,
                },
                MockResponse::GatedRecordAck {
                    ack_up_to_offset: 0,
                    gate: Arc::clone(&gate),
                },
            ],
        ));
        env.set_token_responses(vec![MockTokenResponse::ok("token-1")]);
        let table = CString::new(TABLE_NAME).unwrap();
        let client_id = CString::new(CLIENT_ID).unwrap();
        let client_secret = CString::new(CLIENT_SECRET).unwrap();
        let mut options = crate::utils::ffi_default_config();
        options.record_type = ZEROBUS_RECORD_TYPE_JSON;
        options.recovery = false;
        options.flush_timeout_ms = flush_timeout_ms;
        let mut result = new_result();
        let stream = zerobus_ffi::zerobus_sdk_create_stream(
            env.sdk,
            table.as_ptr(),
            ptr::null(),
            0,
            client_id.as_ptr(),
            client_secret.as_ptr(),
            &options,
            &mut result,
        );
        assert!(
            result.success && !stream.is_null(),
            "{:?}",
            take_error(&mut result)
        );
        let record = CString::new("{}").unwrap();
        assert_eq!(
            zerobus_ffi::zerobus_stream_ingest_json_record(stream, record.as_ptr(), &mut result),
            0
        );
        env.rt.block_on(async {
            tokio::time::timeout(
                std::time::Duration::from_secs(10),
                gate.wait_until_entered(),
            )
            .await
            .expect("the server must hold the ack during close");
        });
        (stream, gate)
    }

    #[test]
    fn ffi_close_async_retains_stream_after_free() {
        struct Completion {
            stream: std::sync::Weak<databricks_zerobus_ingest_sdk::ZerobusStream>,
            done: std::sync::mpsc::Sender<(bool, bool)>,
        }

        extern "C" fn closed(ok: bool, result: *const CResult, data: *mut c_void) {
            // SAFETY: this one-shot callback owns the box and may read result until it returns.
            let completion = unsafe { Box::from_raw(data.cast::<Completion>()) };
            let success = ok && unsafe { (*result).success };
            let _ = completion
                .done
                .send((success, completion.stream.strong_count() > 0));
        }

        let env = FfiEnv::new();
        let (stream, gate) = stream_with_gated_ack(&env, 10_000);
        let mut result = new_result();
        // Observe the handle without keeping the stream alive. The FFI owns
        // the Arc::into_raw reference and releases it in zerobus_stream_free.
        let handle = std::mem::ManuallyDrop::new(unsafe {
            Arc::from_raw(stream as *const databricks_zerobus_ingest_sdk::ZerobusStream)
        });
        let (done, rx) = std::sync::mpsc::channel();
        let completion = Box::new(Completion {
            stream: Arc::downgrade(&handle),
            done,
        });
        assert!(zerobus_ffi::zerobus_stream_close_async(
            stream,
            Some(closed),
            Box::into_raw(completion).cast(),
            &mut result,
        ));
        zerobus_stream_free(stream);
        zerobus_sdk_free(env.sdk);
        assert!(matches!(
            rx.try_recv(),
            Err(std::sync::mpsc::TryRecvError::Empty)
        ));
        gate.release();
        let (success, alive) = rx.recv_timeout(std::time::Duration::from_secs(10)).unwrap();
        assert!(success);
        assert!(alive, "the stream must outlive the close callback");
    }

    #[test]
    fn ffi_close_async_reports_flush_timeout_to_its_callback() {
        type Sender = std::sync::mpsc::Sender<(bool, bool, i32, i32)>;
        extern "C" fn closed(ok: bool, result: *const CResult, data: *mut c_void) {
            // SAFETY: the callback owns the sender and may read the result until it returns.
            let done = unsafe { Box::from_raw(data.cast::<Sender>()) };
            let result = unsafe { &*result };
            let _ = done.send((ok, result.success, result.error_code, result.grpc_code));
        }

        let env = FfiEnv::new();
        let (stream, gate) = stream_with_gated_ack(&env, 50);
        let (done, callback) = std::sync::mpsc::channel::<(bool, bool, i32, i32)>();
        let mut result = new_result();
        assert!(zerobus_ffi::zerobus_stream_close_async(
            stream,
            Some(closed),
            Box::into_raw(Box::new(done)).cast(),
            &mut result,
        ));
        assert!(result.success);
        let outcome = callback.recv_timeout(Duration::from_secs(10)).unwrap();
        assert_eq!(
            outcome,
            (
                false,
                false,
                zerobus_ffi::ZEROBUS_ERROR_STREAM_CLOSED,
                tonic::Code::DeadlineExceeded as i32
            ),
        );
        gate.release();
        env.teardown(&[stream], &mut result);
    }

    const PAT_TOKEN: &str = "dapi-test-token";
    const IDP_TOKEN: &str = "idp-jwt-token";
    const EXCHANGED_TOKEN: &str = "dbx-exchanged-token";
    const MINTED_TOKEN: &str = "minted-token";
    const FEDERATED_CLIENT_ID: &str = "sp-client-id";
    /// `Basic` + base64("test-client-id:test-client-secret").
    const MINT_BASIC_AUTH: &str = "Basic dGVzdC1jbGllbnQtaWQ6dGVzdC1jbGllbnQtc2VjcmV0";

    fn alloc(text: &str) -> *mut c_char {
        zerobus_alloc_cstring(text.as_ptr(), text.len())
    }

    struct OwnedCredentials {
        client_id: *mut c_char,
        client_secret: *mut c_char,
        token: *mut c_char,
        spoil: bool,
        frees: AtomicUsize,
    }

    extern "C" fn free_credentials(user_data: *mut c_void) {
        let owned = unsafe { &*(user_data as *const OwnedCredentials) };
        if owned.spoil {
            for text in [owned.client_id, owned.client_secret, owned.token] {
                unsafe { *text = 0 };
            }
        }
        owned.frees.fetch_add(1, Ordering::SeqCst);
    }

    extern "C" fn headers_callback(_user_data: *mut c_void, out: *mut CHeaders) {
        let headers = zerobus_alloc_header_array(1);
        unsafe {
            *headers = CHeader {
                key: alloc("authorization"),
                value: alloc("Bearer from-callback"),
            };
            ptr::write(
                out,
                CHeaders {
                    struct_size: std::mem::size_of::<CHeaders>(),
                    headers,
                    count: 1,
                    error_message: ptr::null_mut(),
                },
            );
        }
    }

    extern "C" fn idp_token_callback(_user_data: *mut c_void, out: *mut CIdpToken) {
        unsafe {
            (*out).token = alloc(IDP_TOKEN);
            (*out).error_message = ptr::null_mut();
            (*out).is_retryable = false;
        }
    }

    type AuthCreateOutcome = (usize, bool, Option<String>);

    extern "C" fn send_auth_create_outcome(
        stream: *mut CZerobusStream,
        result: *const CResult,
        user_data: *mut c_void,
    ) {
        let (sender, count) = unsafe {
            &*(user_data as *const (std::sync::mpsc::Sender<AuthCreateOutcome>, AtomicUsize))
        };
        count.fetch_add(1, Ordering::SeqCst);
        let result = unsafe { &*result };
        let message = (!result.error_message.is_null()).then(|| {
            unsafe { CStr::from_ptr(result.error_message) }
                .to_string_lossy()
                .into_owned()
        });
        let _ = sender.send((stream as usize, result.success, message));
    }

    /// Also proves the create copies the credential strings before the free hook spoils them.
    #[test]
    fn create_stream_with_auth_reaches_each_auth_kind() {
        setup_tracing();
        let table = CString::new(TABLE_NAME).unwrap();
        let mut options = crate::utils::ffi_default_config();
        options.record_type = ZEROBUS_RECORD_TYPE_JSON;
        options.recovery = false;

        for (kind, bearer, token_response) in [
            (Kind::HEADERS_PROVIDER, "Bearer from-callback", None),
            (Kind::OAUTH, "Bearer minted-token", Some(MINTED_TOKEN)),
            (Kind::PAT, "Bearer dapi-test-token", None),
            (
                Kind::FEDERATED,
                "Bearer dbx-exchanged-token",
                Some(EXCHANGED_TOKEN),
            ),
        ] {
            for asynchronous in [false, true] {
                let what = format!("kind {} async {}", kind.0, asynchronous);
                let env = FfiEnv::new();
                env.rt.block_on(env.grpc.inject_responses(
                    TABLE_NAME,
                    vec![MockResponse::CreateStream {
                        stream_id: format!("with-auth-{}-{}", kind.0, asynchronous),
                        delay_ms: 0,
                    }],
                ));
                if let Some(token) = token_response {
                    env.set_token_responses(vec![MockTokenResponse::ok(token)]);
                }
                let keeps_credentials = matches!(kind, Kind::OAUTH | Kind::PAT);
                let owned: &'static OwnedCredentials = Box::leak(Box::new(OwnedCredentials {
                    client_id: CString::new(CLIENT_ID).unwrap().into_raw(),
                    client_secret: CString::new(CLIENT_SECRET).unwrap().into_raw(),
                    token: CString::new(PAT_TOKEN).unwrap().into_raw(),
                    spoil: keeps_credentials,
                    frees: AtomicUsize::new(0),
                }));
                let sp_client_id = CString::new(FEDERATED_CLIENT_ID).unwrap();
                let mut auth: CStreamAuth = unsafe { std::mem::zeroed() };
                auth.struct_size = std::mem::size_of::<CStreamAuth>();
                auth.kind = kind;
                auth.user_data = owned as *const OwnedCredentials as *mut c_void;
                auth.free_user_data = Some(free_credentials);
                match kind {
                    Kind::HEADERS_PROVIDER => {
                        auth.token = owned.token;
                        auth.client_id = owned.client_id;
                        auth.headers_callback = Some(headers_callback);
                    }
                    Kind::OAUTH => {
                        auth.token = owned.token;
                        auth.idp_token_callback = Some(idp_token_callback);
                        auth.client_id = owned.client_id;
                        auth.client_secret = owned.client_secret;
                    }
                    Kind::PAT => auth.token = owned.token,
                    Kind::FEDERATED => {
                        auth.idp_token_callback = Some(idp_token_callback);
                        auth.cache_identity = c"go:with-auth".as_ptr();
                        if asynchronous {
                            auth.client_id = sp_client_id.as_ptr();
                        }
                    }
                    _ => unreachable!(),
                }

                let (sender, receiver) = std::sync::mpsc::channel::<AuthCreateOutcome>();
                // Leaked: a late callback after a failed assert must not touch freed memory.
                let completion: &_ = Box::leak(Box::new((sender, AtomicUsize::new(0))));
                let stream = if !asynchronous {
                    let mut result = new_result();
                    result.success = false;
                    let created = zerobus_sdk_create_stream_with_auth(
                        env.sdk,
                        table.as_ptr(),
                        ptr::null(),
                        0,
                        &auth,
                        &options,
                        &mut result,
                    );
                    assert!(
                        !created.is_null(),
                        "{what}: create failed: {:?}",
                        take_error(&mut result)
                    );
                    assert!(result.success, "{what}");
                    created
                } else {
                    let callback_user_data = completion as *const _ as *mut c_void;
                    let mut result = new_result();
                    result.success = false;
                    let started = zerobus_sdk_create_stream_with_auth_async(
                        env.sdk,
                        table.as_ptr(),
                        ptr::null(),
                        0,
                        &auth,
                        &options,
                        Some(send_auth_create_outcome),
                        callback_user_data,
                        &mut result,
                    );
                    assert!(started, "{what}: should schedule");
                    assert!(result.success, "{what}: scheduling should succeed");
                    let (stream_address, success, message) = receiver
                        .recv_timeout(Duration::from_secs(10))
                        .unwrap_or_else(|_| panic!("{what}: no completion"));
                    assert!(success, "{what}: create failed: {message:?}");
                    let stream = stream_address as *mut CZerobusStream;
                    assert!(!stream.is_null(), "{what}");
                    stream
                };

                let auth_headers = env.rt.block_on(env.grpc.get_auth_headers());
                assert_eq!(auth_headers.len(), 1, "{what}");
                assert_eq!(
                    auth_headers[0].authorization.as_deref(),
                    Some(bearer),
                    "{what}"
                );

                match kind {
                    Kind::HEADERS_PROVIDER | Kind::PAT => {
                        assert_eq!(env.oauth.mint_count(), 0, "{what}: no mint");
                    }
                    Kind::OAUTH => {
                        assert_eq!(env.oauth.mint_count(), 1, "{what}");
                        let requests = env.rt.block_on(env.oauth.requests());
                        assert_eq!(
                            requests[0].header("authorization"),
                            Some(MINT_BASIC_AUTH),
                            "{what}: the mint must carry the original credentials"
                        );
                    }
                    Kind::FEDERATED => {
                        let requests = env.rt.block_on(env.oauth.requests());
                        assert_eq!(requests.len(), 1, "{what}: one exchange");
                        let expected_client_id = asynchronous.then_some(FEDERATED_CLIENT_ID);
                        assert_eq!(
                            requests[0].form_value("client_id"),
                            expected_client_id,
                            "{what}: client_id is sent only for workload federation"
                        );
                        assert_eq!(
                            requests[0].form_value("subject_token"),
                            Some(IDP_TOKEN),
                            "{what}"
                        );
                    }
                    _ => unreachable!(),
                }

                assert_eq!(
                    owned.frees.load(Ordering::SeqCst),
                    usize::from(keeps_credentials),
                    "{what}: free before close"
                );
                if keeps_credentials {
                    let credential = if kind == Kind::OAUTH {
                        owned.client_id
                    } else {
                        owned.token
                    };
                    assert_eq!(unsafe { *credential }, 0, "{what}: copied before free");
                }
                let mut close_result = new_result();
                env.teardown(&[stream], &mut close_result);
                // Runtime tasks can release the provider just after stream teardown.
                let deadline = std::time::Instant::now() + Duration::from_secs(5);
                while owned.frees.load(Ordering::SeqCst) == 0
                    && std::time::Instant::now() < deadline
                {
                    std::thread::sleep(Duration::from_millis(5));
                }
                assert_eq!(
                    owned.frees.load(Ordering::SeqCst),
                    1,
                    "{what}: free after close"
                );
                assert_eq!(
                    completion.1.load(Ordering::SeqCst),
                    usize::from(asynchronous),
                    "{what}: completion count"
                );
            }
        }
    }

    /// The auth-based persistent create reaches each supported kind: the
    /// server sees the right `authorization` header on every open.
    #[test]
    fn create_persistent_stream_with_auth_reaches_each_auth_kind() {
        setup_tracing();
        for (kind, bearer, token_response) in [
            (Kind::HEADERS_PROVIDER, "Bearer from-callback", None),
            (Kind::OAUTH, "Bearer minted-token", Some(MINTED_TOKEN)),
            (Kind::PAT, "Bearer dapi-test-token", None),
        ] {
            let what = format!("kind {}", kind.0);
            // Each row has its own FfiEnv, so the mock captures only this open.
            let table = CString::new(TABLE_NAME).unwrap();
            let env = FfiEnv::new();
            if let Some(token) = token_response {
                env.set_token_responses(vec![MockTokenResponse::ok(token)]);
            }
            let owned: &'static OwnedCredentials = Box::leak(Box::new(OwnedCredentials {
                client_id: CString::new(CLIENT_ID).unwrap().into_raw(),
                client_secret: CString::new(CLIENT_SECRET).unwrap().into_raw(),
                token: CString::new(PAT_TOKEN).unwrap().into_raw(),
                spoil: false,
                frees: AtomicUsize::new(0),
            }));
            let mut auth: CStreamAuth = unsafe { std::mem::zeroed() };
            auth.struct_size = std::mem::size_of::<CStreamAuth>();
            auth.kind = kind;
            auth.user_data = owned as *const OwnedCredentials as *mut c_void;
            auth.free_user_data = Some(free_credentials);
            match kind {
                Kind::HEADERS_PROVIDER => auth.headers_callback = Some(headers_callback),
                Kind::OAUTH => {
                    auth.client_id = owned.client_id;
                    auth.client_secret = owned.client_secret;
                }
                Kind::PAT => auth.token = owned.token,
                _ => unreachable!(),
            }

            let mut options = crate::utils::ffi_default_config();
            options.record_type = ZEROBUS_RECORD_TYPE_JSON;
            options.recovery = false;

            let mut result = new_result();
            result.success = false;
            let stream = zerobus_sdk_create_persistent_stream_with_auth(
                env.sdk,
                table.as_ptr(),
                ptr::null(),
                0,
                &auth,
                ptr::null(),
                &options,
                &mut result,
            );
            assert!(
                !stream.is_null(),
                "{what}: create failed: {:?}",
                take_error(&mut result)
            );
            assert!(result.success, "{what}");

            let auth_headers = env.rt.block_on(env.grpc.get_auth_headers());
            assert_eq!(auth_headers.len(), 1, "{what}: one open captured");
            assert_eq!(
                auth_headers[0].authorization.as_deref(),
                Some(bearer),
                "{what}"
            );

            match kind {
                Kind::HEADERS_PROVIDER => {
                    assert_eq!(
                        owned.frees.load(Ordering::SeqCst),
                        0,
                        "{what}: free before close"
                    );
                }
                Kind::OAUTH => {
                    assert_eq!(env.oauth.mint_count(), 1, "{what}");
                    let requests = env.rt.block_on(env.oauth.requests());
                    assert_eq!(
                        requests[0].header("authorization"),
                        Some(MINT_BASIC_AUTH),
                        "{what}: the mint must carry the original credentials"
                    );
                    assert_eq!(
                        owned.frees.load(Ordering::SeqCst),
                        1,
                        "{what}: free after create"
                    );
                }
                Kind::PAT => {
                    assert_eq!(env.oauth.mint_count(), 0, "{what}");
                    assert_eq!(
                        owned.frees.load(Ordering::SeqCst),
                        1,
                        "{what}: free after create"
                    );
                }
                _ => unreachable!(),
            }

            let mut close_result = new_result();
            assert!(
                zerobus_persistent_stream_close(stream, &mut close_result),
                "{what}: close failed: {:?}",
                take_error(&mut close_result)
            );
            zerobus_persistent_stream_free(stream);
            // HEADERS_PROVIDER frees when the closed stream drops the provider,
            // possibly just after free returns; OAUTH and PAT freed at create.
            // Every kind ends with one free.
            let deadline = Instant::now() + Duration::from_secs(5);
            while owned.frees.load(Ordering::SeqCst) == 0 && Instant::now() < deadline {
                std::thread::sleep(Duration::from_millis(5));
            }
            assert_eq!(
                owned.frees.load(Ordering::SeqCst),
                1,
                "{what}: free after close"
            );
            zerobus_sdk_free(env.sdk);
        }
    }
}
