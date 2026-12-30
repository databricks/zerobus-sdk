use std::cell::Cell;
use std::future::Future;

use pyo3::prelude::*;
use tokio::runtime::Runtime;
use tokio::sync::RwLock;

use crate::common::NonRetriableException;

thread_local! {
    static IN_CALLBACK: Cell<bool> = const { Cell::new(false) };
}

/// Marks user callback execution, including nested calls, until the scope ends.
pub(crate) struct CallbackScope {
    previous: bool,
}

impl CallbackScope {
    pub(crate) fn enter() -> Self {
        Self {
            previous: IN_CALLBACK.with(|flag| flag.replace(true)),
        }
    }
}

impl Drop for CallbackScope {
    fn drop(&mut self) {
        IN_CALLBACK.with(|flag| flag.set(self.previous));
    }
}

pub(crate) const BLOCKING_CALL_IN_CALLBACK_MESSAGE: &str = "Blocking SDK methods (such as flush, close, wait_for_offset, ingest_record_offset and create_stream) cannot be called from an AckCallback: callbacks run on SDK threads that must not block. Hand the work to the thread that owns the stream instead.";

/// Whether the current thread is running an `AckCallback`.
pub(crate) fn in_callback() -> bool {
    IN_CALLBACK.with(Cell::get)
}

pub(crate) fn check_not_in_callback() -> PyResult<()> {
    if in_callback() {
        Err(NonRetriableException::new_err(
            BLOCKING_CALL_IN_CALLBACK_MESSAGE,
        ))
    } else {
        Ok(())
    }
}

/// Reads stream state that a callback may ask for, such as `is_closed`. A
/// callback must not wait, so there it reads only a free lock and returns
/// `held` while a writer has it.
pub(crate) fn read_state<S: Send + Sync, T: Send>(
    py: Python<'_>,
    runtime: &Runtime,
    lock: &RwLock<S>,
    held: T,
    read: impl FnOnce(&S) -> T + Send,
) -> T {
    if in_callback() {
        return lock.try_read().map_or(held, |guard| read(&guard));
    }
    py.detach(|| runtime.block_on(async { read(&*lock.read().await) }))
}

/// Do not enter Tokio from a callback running on its worker thread.
pub(crate) fn block_on<F, T>(runtime: &Runtime, future: F) -> PyResult<T>
where
    F: Future<Output = PyResult<T>>,
{
    check_not_in_callback()?;
    runtime.block_on(future)
}

/// TESTING ONLY: calls `callback.on_ack(offset)` and then
/// `callback.on_error(offset, error_message)` on a Tokio worker thread, the way
/// a stream does, so Python tests can check what a callback may call.
#[cfg(feature = "testing")]
#[pyfunction]
pub(crate) fn _run_ack_callback(
    py: Python<'_>,
    callback: Py<crate::common::AckCallback>,
    offset: i64,
    error_message: String,
) -> PyResult<()> {
    use databricks_zerobus_ingest_sdk::AckCallback as _;

    let wrapper = crate::common::AckCallbackWrapper::new(callback);
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .build()
        .map_err(|e| pyo3::exceptions::PyRuntimeError::new_err(e.to_string()))?;
    py.detach(move || {
        runtime.block_on(async move {
            tokio::spawn(async move {
                wrapper.on_ack(offset);
                wrapper.on_error(offset, &error_message);
            })
            .await
        })
    })
    .map_err(|e| pyo3::exceptions::PyRuntimeError::new_err(e.to_string()))
}

/// TESTING ONLY: runs a no-op future through [`block_on`] on `sdk`'s runtime, so
/// Python tests can reach its guard from a callback.
#[cfg(feature = "testing")]
#[pyfunction]
pub(crate) fn _block_on_noop(
    py: Python<'_>,
    sdk: PyRef<'_, crate::sync_wrapper::ZerobusSdk>,
) -> PyResult<()> {
    let runtime = sdk.runtime.clone();
    py.detach(|| block_on(&runtime, async { Ok(()) }))
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;

    use databricks_zerobus_ingest_sdk::AckCallback as RustAckCallback;
    use pyo3::ffi::c_str;
    use pyo3::types::PyDict;

    use super::*;
    use crate::common::{AckCallback, AckCallbackWrapper};

    const EXPECTED_MESSAGE: &str = "Blocking SDK methods (such as flush, close, wait_for_offset, ingest_record_offset and create_stream) cannot be called from an AckCallback: callbacks run on SDK threads that must not block. Hand the work to the thread that owns the stream instead.";

    #[pyclass]
    struct BlockingMethods {
        runtime: Arc<Runtime>,
        polled: Arc<AtomicBool>,
        open: Arc<RwLock<bool>>,
        closing: Arc<RwLock<bool>>,
    }

    #[pymethods]
    impl BlockingMethods {
        fn flush(&self, py: Python<'_>) -> PyResult<()> {
            let polled = self.polled.clone();
            py.detach(|| {
                block_on(&self.runtime, async move {
                    polled.store(true, Ordering::SeqCst);
                    Ok(())
                })
            })
        }

        fn wait_for_offset(&self, py: Python<'_>, _offset: i64) -> PyResult<()> {
            self.flush(py)
        }

        // Stand-ins for a stream's `is_closed`, one with a free lock and one whose
        // lock a closing writer holds.
        fn is_closed(&self, py: Python<'_>) -> bool {
            read_state(py, &self.runtime, &self.open, true, |closed| *closed)
        }

        fn closing_is_closed(&self, py: Python<'_>) -> bool {
            read_state(py, &self.runtime, &self.closing, true, |closed| *closed)
        }
    }

    #[test]
    fn callbacks_reject_blocking_calls_without_polling() {
        Python::initialize();
        let runtime = Arc::new(
            tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
                .unwrap(),
        );
        let polled = Arc::new(AtomicBool::new(false));
        let closing = Arc::new(RwLock::new(false));
        let _closing_writer = closing.clone().try_write_owned().unwrap();
        Python::attach(|py| {
            let locals = PyDict::new(py);
            locals
                .set_item("AckCallback", py.get_type::<AckCallback>())
                .unwrap();
            locals
                .set_item("Sdk", py.get_type::<crate::sync_wrapper::ZerobusSdk>())
                .unwrap();
            locals
                .set_item(
                    "TableProperties",
                    py.get_type::<crate::common::TableProperties>(),
                )
                .unwrap();
            locals
                .set_item(
                    "methods",
                    Py::new(
                        py,
                        BlockingMethods {
                            runtime: runtime.clone(),
                            polled: polled.clone(),
                            open: Arc::new(RwLock::new(false)),
                            closing: closing.clone(),
                        },
                    )
                    .unwrap(),
                )
                .unwrap();
            py.run(
                c_str!(
                    r#"
errors = []
states = []
sdk = Sdk("http://localhost", "http://localhost")
props = TableProperties("catalog.schema.table")
class Callback(AckCallback):
    def _check(self):
        for call in (methods.flush, lambda: methods.wait_for_offset(1),
                     lambda: sdk.create_stream("id", "secret", props),
                     lambda: sdk.create_unary_client("catalog.schema.table", client_id="id", client_secret="secret")):
            try:
                call()
            except BaseException as error:
                errors.append((type(error).__name__, str(error)))
        states.append((methods.is_closed(), methods.closing_is_closed()))
    def on_ack(self, offset):
        self._check()
    def on_error(self, offset, message):
        self._check()
        raise ValueError("callback error")
callback = Callback()
"#
                ),
                Some(&locals),
                Some(&locals),
            )
            .unwrap();
            let callback: Py<AckCallback> = locals
                .get_item("callback")
                .unwrap()
                .unwrap()
                .extract()
                .unwrap();
            let wrapper = AckCallbackWrapper::new(callback);
            py.detach(|| {
                runtime.block_on(async move {
                    tokio::spawn(async move {
                        wrapper.on_ack(1);
                        assert!(check_not_in_callback().is_ok());
                        wrapper.on_error(2, "error");
                        assert!(check_not_in_callback().is_ok());
                    })
                    .await
                    .unwrap();
                });
            });
            let errors: Vec<(String, String)> = locals
                .get_item("errors")
                .unwrap()
                .unwrap()
                .extract()
                .unwrap();
            assert_eq!(
                errors,
                vec![
                    (
                        "NonRetriableException".to_string(),
                        EXPECTED_MESSAGE.to_string()
                    );
                    8
                ]
            );
            let states: Vec<(bool, bool)> = locals
                .get_item("states")
                .unwrap()
                .unwrap()
                .extract()
                .unwrap();
            assert_eq!(states, vec![(false, true); 2]);
            // Outside a callback the getter waits for the lock as before.
            let outside: bool = py
                .eval(c_str!("methods.is_closed()"), Some(&locals), Some(&locals))
                .unwrap()
                .extract()
                .unwrap();
            assert!(!outside);
        });
        assert!(!polled.load(Ordering::SeqCst));
    }

    #[test]
    fn callback_scope_restores_state_after_nesting_and_unwind() {
        assert!(check_not_in_callback().is_ok());
        {
            let _outer = CallbackScope::enter();
            assert!(check_not_in_callback().is_err());
            let _ = std::panic::catch_unwind(|| {
                let _inner = CallbackScope::enter();
                panic!("test unwind");
            });
            assert!(check_not_in_callback().is_err());
            assert!(std::thread::spawn(|| check_not_in_callback().is_ok())
                .join()
                .unwrap());
        }
        assert!(check_not_in_callback().is_ok());
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        assert_eq!(block_on(&runtime, async { Ok(42) }).unwrap(), 42);
    }
}
