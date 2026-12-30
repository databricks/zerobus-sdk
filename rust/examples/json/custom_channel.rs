//! JSON ingestion through a gRPC channel the application builds itself.
//!
//! The SDK normally opens its own tonic channels. Here the application builds
//! one with its own TLS and HTTP/2 settings, adds tower middleware (a request
//! logger standing in for tracing or metrics), and hands it to the SDK.
//!
//! Records are queued in a loop and confirmed with one `flush()` at the end.

use std::error::Error;
use std::time::Duration;

use databricks_zerobus_ingest_sdk::{JsonString, ZerobusSdk};
use tonic::transport::{ClientTlsConfig, Endpoint};

#[path = "../config.rs"]
mod config;
use config::ExampleConfig;

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let config = ExampleConfig::from_env()?;

    // 1. The application's own transport: TLS, keepalive, and middleware.
    let channel = Endpoint::from_shared(config.server_endpoint.clone())?
        .tls_config(ClientTlsConfig::new().with_native_roots())?
        .http2_keep_alive_interval(Duration::from_secs(30))
        .keep_alive_while_idle(true)
        .connect_lazy();
    let channel = tower::ServiceBuilder::new()
        .map_request(|request: http::Request<tonic::body::Body>| {
            println!("gRPC call: {}", request.uri().path());
            request
        })
        .service(channel);

    // 2. Hand it to the SDK. TLS and proxying now belong to the channel.
    let sdk = ZerobusSdk::builder()
        .endpoint(&config.server_endpoint)
        .unity_catalog_url(&config.workspace_url)
        .grpc_channel(channel)
        .build()?;

    let mut stream = sdk
        .stream_builder()
        .table(&config.table_name)
        .oauth(&config.client_id, &config.client_secret)
        .json()
        .build()
        .await?;

    // 3. Queue records without waiting, then flush once for all acknowledgments.
    let now = chrono::Utc::now().timestamp_micros();
    for id in 0..100 {
        let record = format!(
            r#"{{"id": {id}, "customer_name": "Customer {id}", "product_name": "Widget", "quantity": 1, "price": 9.99, "status": "pending", "created_at": {now}, "updated_at": {now}}}"#
        );
        stream.ingest_record_offset(JsonString(record)).await?;
    }
    stream.flush().await?;
    println!("All records acknowledged");

    stream.close().await?;
    Ok(())
}
