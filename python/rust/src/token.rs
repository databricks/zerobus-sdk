use std::future::Future;
use std::time::UNIX_EPOCH;

use databricks_zerobus_ingest_sdk::schema::SchemaFetchOptions;
use databricks_zerobus_ingest_sdk::{DefaultTokenFactory, OAuthToken, ZerobusError, ZerobusResult};
use pyo3::prelude::*;
use pyo3_async_runtimes::tokio::{future_into_py, get_runtime};

use crate::common::{lossy_str, map_error};

/// `(access_token, expires_at_unix_ms)`. The Python layer builds the public
/// `OAuthToken`; abi3 has no native `datetime` constructor.
type RawToken = (String, Option<u64>);

fn to_raw(token: OAuthToken) -> RawToken {
    let expires_at_ms = token
        .expires_at
        .and_then(|at| at.duration_since(UNIX_EPOCH).ok())
        .map(|d| d.as_millis() as u64);
    (token.access_token, expires_at_ms)
}

/// Runs a mint from synchronous code. A caller already inside a Tokio runtime,
/// such as a `HeadersProvider`, can't `block_on`, so there the mint gets its
/// own thread and current-thread runtime, which don't depend on the caller's
/// runtime workers being free.
fn block_on_mint<T: Send>(mint: impl Future<Output = ZerobusResult<T>> + Send) -> ZerobusResult<T> {
    if tokio::runtime::Handle::try_current().is_err() {
        return get_runtime().block_on(mint);
    }
    std::thread::scope(|scope| {
        scope
            .spawn(|| {
                let rt = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .map_err(|e| {
                        ZerobusError::TokenFetchError(format!(
                            "failed to start a runtime for the token request: {e}"
                        ))
                    })?;
                let result = rt.block_on(mint);
                // Dropping would wait for a still-running spawn_blocking task
                // (reqwest's getaddrinfo), holding this call past the 30s bound.
                rt.shutdown_background();
                result
            })
            .join()
            .unwrap_or_else(|panic| std::panic::resume_unwind(panic))
    })
}

/// Blocking token fetch backing `zerobus.get_token`.
#[pyfunction]
pub fn get_token(
    py: Python<'_>,
    #[pyo3(from_py_with = lossy_str)] workspace_url: String,
    #[pyo3(from_py_with = lossy_str)] table_name: String,
    #[pyo3(from_py_with = lossy_str)] client_id: String,
    #[pyo3(from_py_with = lossy_str)] client_secret: String,
    #[pyo3(from_py_with = lossy_str)] workspace_id: String,
) -> PyResult<RawToken> {
    py.detach(|| {
        block_on_mint(DefaultTokenFactory::get_token_with_expiry(
            &workspace_url,
            &table_name,
            &client_id,
            &client_secret,
            &workspace_id,
            &SchemaFetchOptions::default(),
        ))
    })
    .map(to_raw)
    .map_err(map_error)
}

/// Async token fetch backing `zerobus.sdk.aio.get_token`.
#[pyfunction(name = "get_token")]
pub fn get_token_async(
    py: Python<'_>,
    #[pyo3(from_py_with = lossy_str)] workspace_url: String,
    #[pyo3(from_py_with = lossy_str)] table_name: String,
    #[pyo3(from_py_with = lossy_str)] client_id: String,
    #[pyo3(from_py_with = lossy_str)] client_secret: String,
    #[pyo3(from_py_with = lossy_str)] workspace_id: String,
) -> PyResult<Bound<'_, PyAny>> {
    future_into_py(py, async move {
        DefaultTokenFactory::get_token_with_expiry(
            &workspace_url,
            &table_name,
            &client_id,
            &client_secret,
            &workspace_id,
            &SchemaFetchOptions::default(),
        )
        .await
        .map(to_raw)
        .map_err(map_error)
    })
}
