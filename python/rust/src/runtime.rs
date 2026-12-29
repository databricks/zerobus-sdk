use std::cell::Cell;
use std::future::Future;

use pyo3::prelude::*;
use tokio::runtime::Runtime;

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

pub(crate) const BLOCKING_CALL_IN_CALLBACK_MESSAGE: &str = "Blocking SDK methods (such as flush, close, wait_for_offset, ingest_record_offset and create_stream) cannot be called from an AckCallback: callbacks run on SDK threads that must not block. Hand the work to another thread instead.";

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

/// Do not enter Tokio from a callback running on its worker thread.
pub(crate) fn block_on<F, T>(runtime: &Runtime, future: F) -> PyResult<T>
where
    F: Future<Output = PyResult<T>>,
{
    check_not_in_callback()?;
    runtime.block_on(future)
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

    const EXPECTED_MESSAGE: &str = "Blocking SDK methods (such as flush, close, wait_for_offset, ingest_record_offset and create_stream) cannot be called from an AckCallback: callbacks run on SDK threads that must not block. Hand the work to another thread instead.";

    #[pyclass]
    struct BlockingMethods {
        runtime: Arc<Runtime>,
        polled: Arc<AtomicBool>,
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
                        },
                    )
                    .unwrap(),
                )
                .unwrap();
            py.run(
                c_str!(
                    r#"
errors = []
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
