#![allow(non_local_definitions)]

use pyo3::prelude::*;
use pyo3::types::PyAnyMethods;

mod arrow;
mod async_wrapper;
mod auth;
mod common;
mod persistent;
mod runtime;
mod sync_wrapper;
mod token;
mod unary;

#[pymodule]
fn _zerobus_core(py: Python, m: &Bound<'_, PyModule>) -> PyResult<()> {
    // Initialize tracing with environment variable support
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .try_init()
        .ok();

    // Initialize pyo3-async-runtimes with tokio runtime
    let mut builder = tokio::runtime::Builder::new_multi_thread();
    builder.enable_time();
    builder.enable_io();
    pyo3_async_runtimes::tokio::init(builder);

    // Add common types
    m.add_class::<common::RecordType>()?;
    m.add_class::<common::StreamConfigurationOptions>()?;
    m.add_class::<common::TableProperties>()?;
    m.add_class::<common::AckCallback>()?;
    m.add_class::<persistent::PersistentStreamSettings>()?;
    m.add_class::<unary::UnaryClientOptions>()?;
    m.add_class::<unary::UnaryIngestResult>()?;

    // Add exception types
    m.add(
        "ZerobusException",
        py.get_type::<common::ZerobusException>(),
    )?;
    m.add(
        "NonRetriableException",
        py.get_type::<common::NonRetriableException>(),
    )?;

    // Add authentication classes
    m.add_class::<auth::HeadersProvider>()?;
    m.add_class::<auth::IdpSupplier>()?;
    m.add_function(wrap_pyfunction!(token::get_token, m)?)?;
    #[cfg(feature = "testing")]
    m.add_function(wrap_pyfunction!(runtime::_run_ack_callback, m)?)?;
    #[cfg(feature = "testing")]
    m.add_function(wrap_pyfunction!(runtime::_block_on_noop, m)?)?;
    #[cfg(feature = "testing")]
    m.add_function(wrap_pyfunction!(async_wrapper::_recreate_with_handoff, m)?)?;

    let sys_modules = py.import("sys")?.getattr("modules")?;

    // Add arrow submodule
    let arrow_module = PyModule::new(py, "arrow")?;
    arrow_module.add_class::<arrow::IPCCompression>()?;
    arrow_module.add_class::<arrow::ArrowStreamConfigurationOptions>()?;
    arrow_module.add_class::<arrow::ZerobusArrowStream>()?;
    arrow_module.add_class::<arrow::AsyncZerobusArrowStream>()?;
    m.add_submodule(&arrow_module)?;
    sys_modules.set_item("zerobus._zerobus_core.arrow", &arrow_module)?;

    // Add sync submodule
    let sync_module = PyModule::new(py, "sync")?;
    sync_module.add_class::<sync_wrapper::ZerobusSdk>()?;
    sync_module.add_class::<sync_wrapper::ZerobusStream>()?;
    sync_module.add_class::<sync_wrapper::PersistentStream>()?;
    sync_module.add_class::<sync_wrapper::RecordAcknowledgment>()?;
    sync_module.add_class::<unary::UnaryClient>()?;
    m.add_submodule(&sync_module)?;
    sys_modules.set_item("zerobus._zerobus_core.sync", &sync_module)?;

    // Add aio (async) submodule
    let aio_module = PyModule::new(py, "aio")?;
    aio_module.add_class::<async_wrapper::ZerobusSdk>()?;
    aio_module.add_class::<async_wrapper::ZerobusStream>()?;
    aio_module.add_class::<async_wrapper::PersistentStream>()?;
    aio_module.add_class::<async_wrapper::PyAckFuture>()?;
    aio_module.add_class::<unary::AsyncUnaryClient>()?;
    aio_module.add_function(wrap_pyfunction!(token::get_token_async, &aio_module)?)?;
    m.add_submodule(&aio_module)?;
    sys_modules.set_item("zerobus._zerobus_core.aio", &aio_module)?;

    Ok(())
}
