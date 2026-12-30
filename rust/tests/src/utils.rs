#![allow(dead_code)]

use std::collections::HashMap;
use std::io::Cursor;
use std::sync::{Arc, Mutex, Once};

use arrow_array::{Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema as ArrowSchema};
use async_trait::async_trait;
use databricks_zerobus_ingest_sdk::{AckCallback, HeadersProvider, ZerobusResult};
use prost_reflect::prost_types;
use tracing_subscriber::EnvFilter;

static SETUP: Once = Once::new();

/// Returns the default stream options from the FFI's `zerobus_get_default_config`.
pub fn ffi_default_config() -> zerobus_ffi::CStreamConfigurationOptions {
    let mut options = zerobus_ffi::CStreamConfigurationOptions {
        struct_size: std::mem::size_of::<zerobus_ffi::CStreamConfigurationOptions>(),
        ..unsafe { std::mem::zeroed() }
    };
    assert!(zerobus_ffi::zerobus_get_default_config(&mut options));
    options
}

/// Moves a paused Tokio clock close enough to the platform's maximum `Instant` that
/// adding `u64::MAX` milliseconds overflows, while retaining enough headroom for
/// Tokio's 30-year far-future timer fallback.
pub async fn advance_tokio_time_near_instant_limit() {
    const HEADROOM_SECS: u64 = 31 * 365 * 24 * 60 * 60;

    let now = tokio::time::Instant::now();
    let mut low = 0_u64;
    let mut high = u64::MAX;
    while low < high {
        let mid = (low as u128 + high as u128).div_ceil(2) as u64;
        if now
            .checked_add(std::time::Duration::from_secs(mid))
            .is_some()
        {
            low = mid;
        } else {
            high = mid - 1;
        }
    }

    assert!(
        low > HEADROOM_SECS,
        "platform Instant range must accommodate Tokio's far-future timer"
    );
    tokio::time::advance(std::time::Duration::from_secs(low - HEADROOM_SECS)).await;
}

/// Runs a future while preventing a paused Tokio clock from auto-advancing, with a
/// wall-clock watchdog so a regression cannot hang the test indefinitely.
pub async fn run_with_paused_time_watchdog<F: std::future::Future>(future: F) -> F::Output {
    let keep_clock_active = tokio::spawn(std::future::poll_fn(|cx| {
        cx.waker().wake_by_ref();
        std::task::Poll::<()>::Pending
    }));
    let (watchdog_tx, watchdog_rx) = tokio::sync::oneshot::channel();
    std::thread::spawn(move || {
        std::thread::sleep(std::time::Duration::from_secs(5));
        let _ = watchdog_tx.send(());
    });

    let output = tokio::select! {
        output = future => output,
        _ = watchdog_rx => panic!("operation exceeded the five-second wall-clock watchdog"),
    };
    keep_clock_active.abort();
    output
}

/// Keeps virtual time fixed during real I/O; the timeout only detects a hung test.
pub async fn run_with_paused_time_watchdog_timeout<F: std::future::Future>(
    future: F,
    timeout: std::time::Duration,
) -> F::Output {
    let keep_clock_active = tokio::spawn(std::future::poll_fn(|cx| {
        cx.waker().wake_by_ref();
        std::task::Poll::<()>::Pending
    }));
    let (watchdog_tx, watchdog_rx) = tokio::sync::oneshot::channel();
    let (_cancel_tx, cancel_rx) = std::sync::mpsc::channel::<()>();
    std::thread::spawn(move || {
        if matches!(
            cancel_rx.recv_timeout(timeout),
            Err(std::sync::mpsc::RecvTimeoutError::Timeout)
        ) {
            let _ = watchdog_tx.send(());
        }
    });

    let output = tokio::select! {
        output = future => output,
        _ = watchdog_rx => panic!("operation exceeded the {timeout:?} wall-clock watchdog"),
    };
    keep_clock_active.abort();
    output
}

/// Under `run_with_paused_time_watchdog_timeout` timers never fire on their own, so this polls by
/// yielding instead of sleeping.
pub async fn yield_until(mut condition: impl FnMut() -> bool) {
    while !condition() {
        tokio::task::yield_now().await;
    }
}

#[derive(Default)]
pub struct TestHeadersProvider {}

#[async_trait]
impl HeadersProvider for TestHeadersProvider {
    async fn get_headers(&self) -> ZerobusResult<HashMap<&'static str, String>> {
        let mut headers = HashMap::new();
        headers.insert("authorization", "Bearer test_token".to_string());
        headers.insert("x-databricks-zerobus-table-name", "test_table".to_string());
        Ok(headers)
    }
}

/// A headers provider that also sends a base64-encoded `-bin` header.
pub struct BinaryHeadersProvider(pub &'static str);

#[async_trait]
impl HeadersProvider for BinaryHeadersProvider {
    async fn get_headers(&self) -> ZerobusResult<HashMap<&'static str, String>> {
        let mut headers = TestHeadersProvider::default().get_headers().await?;
        headers.insert("x-test-bin", self.0.to_string());
        Ok(headers)
    }
}

/// A headers provider with no `authorization` header, only a table-name header whose
/// value differs from the builder's table, so the wire test can tell forwarding from
/// replacement.
pub struct TableNameOnlyHeadersProvider(pub &'static str);

#[async_trait]
impl HeadersProvider for TableNameOnlyHeadersProvider {
    async fn get_headers(&self) -> ZerobusResult<HashMap<&'static str, String>> {
        Ok(HashMap::from([(
            "x-databricks-zerobus-table-name",
            self.0.to_string(),
        )]))
    }
}

/// A headers provider that counts header fetches and `invalidate()` calls, for asserting
/// credential re-mint behavior on auth failures.
#[derive(Default)]
pub struct CountingHeadersProvider {
    pub get_headers_calls: Arc<std::sync::atomic::AtomicUsize>,
    pub invalidations: Arc<std::sync::atomic::AtomicUsize>,
}

#[async_trait]
impl HeadersProvider for CountingHeadersProvider {
    async fn get_headers(&self) -> ZerobusResult<HashMap<&'static str, String>> {
        self.get_headers_calls
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let mut headers = HashMap::new();
        headers.insert("authorization", "Bearer test_token".to_string());
        headers.insert("x-databricks-zerobus-table-name", "test_table".to_string());
        Ok(headers)
    }

    async fn invalidate(&self) {
        self.invalidations
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }
}

/// A headers provider whose invalidation never completes, for verifying that a custom
/// provider cannot stall Arrow recovery indefinitely.
#[derive(Default)]
pub struct HangingInvalidationHeadersProvider {
    pub invalidations: Arc<std::sync::atomic::AtomicUsize>,
    pub cancellations: Arc<std::sync::atomic::AtomicUsize>,
    pub invalidation_armed: Arc<tokio::sync::Notify>,
}

struct InvalidationCancellationGuard(Arc<std::sync::atomic::AtomicUsize>);

impl Drop for InvalidationCancellationGuard {
    fn drop(&mut self) {
        self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }
}

#[async_trait]
impl HeadersProvider for HangingInvalidationHeadersProvider {
    async fn get_headers(&self) -> ZerobusResult<HashMap<&'static str, String>> {
        let mut headers = HashMap::new();
        headers.insert("authorization", "Bearer test_token".to_string());
        headers.insert("x-databricks-zerobus-table-name", "test_table".to_string());
        Ok(headers)
    }

    async fn invalidate(&self) {
        self.invalidations
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.invalidation_armed.notify_one();
        let _guard = InvalidationCancellationGuard(Arc::clone(&self.cancellations));
        std::future::pending::<()>().await;
    }
}

/// A headers provider whose next fetch after [`stall_next`](Self::stall_next) never
/// completes. It signals `stalled` when that fetch starts.
#[derive(Default)]
pub struct StallingHeadersProvider {
    stall_next: std::sync::atomic::AtomicBool,
    pub stalled: Arc<tokio::sync::Notify>,
}

impl StallingHeadersProvider {
    pub fn stall_next(&self) {
        self.stall_next
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }
}

#[async_trait]
impl HeadersProvider for StallingHeadersProvider {
    async fn get_headers(&self) -> ZerobusResult<HashMap<&'static str, String>> {
        if self
            .stall_next
            .swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            self.stalled.notify_one();
            std::future::pending::<()>().await;
        }
        TestHeadersProvider::default().get_headers().await
    }
}

/// Helper function to create a simple descriptor proto for testing.
pub fn create_test_descriptor_proto() -> Option<prost_types::DescriptorProto> {
    Some(prost_types::DescriptorProto {
        name: Some("TestMessage".to_string()),
        field: vec![
            prost_types::FieldDescriptorProto {
                name: Some("id".to_string()),
                number: Some(1),
                r#type: Some(prost_types::field_descriptor_proto::Type::Int64 as i32),
                ..Default::default()
            },
            prost_types::FieldDescriptorProto {
                name: Some("message".to_string()),
                number: Some(2),
                r#type: Some(prost_types::field_descriptor_proto::Type::String as i32),
                ..Default::default()
            },
        ],
        ..Default::default()
    })
}

/// Create a test Arrow schema matching the protobuf descriptor.
pub fn create_test_arrow_schema() -> Arc<ArrowSchema> {
    Arc::new(ArrowSchema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("message", DataType::Utf8, true),
    ]))
}

/// Create a test RecordBatch with the given data.
pub fn create_test_record_batch(
    schema: Arc<ArrowSchema>,
    ids: Vec<i64>,
    messages: Vec<Option<&str>>,
) -> RecordBatch {
    let id_array = Int64Array::from(ids);
    let message_array = StringArray::from(messages);

    RecordBatch::try_new(schema, vec![Arc::new(id_array), Arc::new(message_array)])
        .expect("Failed to create RecordBatch")
}

/// Serialise a [`RecordBatch`] into Arrow IPC stream bytes, as an FFI caller would produce.
pub fn record_batch_to_ipc_bytes(batch: &RecordBatch) -> bytes::Bytes {
    let mut buf = Vec::new();
    let mut writer =
        arrow_ipc::writer::StreamWriter::try_new(&mut buf, batch.schema_ref()).unwrap();
    writer.write(batch).unwrap();
    writer.finish().unwrap();
    bytes::Bytes::from(buf)
}

/// Create a test Arrow schema with a dictionary-encoded column.
pub fn create_test_dict_schema() -> Arc<ArrowSchema> {
    Arc::new(ArrowSchema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new(
            "category",
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
            true,
        ),
    ]))
}

/// Create a test RecordBatch with a dictionary-encoded column.
pub fn create_test_dict_record_batch(
    schema: Arc<ArrowSchema>,
    ids: Vec<i64>,
    categories: Vec<Option<&str>>,
) -> RecordBatch {
    use arrow_array::types::Int32Type;
    use arrow_array::DictionaryArray;

    let id_array = Int64Array::from(ids);
    let category_array: DictionaryArray<Int32Type> = categories
        .into_iter()
        .collect::<DictionaryArray<Int32Type>>();

    RecordBatch::try_new(schema, vec![Arc::new(id_array), Arc::new(category_array)])
        .expect("Failed to create dictionary RecordBatch")
}

/// Creates a large RecordBatch for testing chunking behavior.
///
/// Produces `num_rows` rows where the `message` column contains a fixed-size string
/// of `payload_bytes_per_row` bytes. The resulting batch is roughly
/// `num_rows * (8 + payload_bytes_per_row)` bytes when IPC-encoded.
pub fn create_large_test_record_batch(
    schema: Arc<ArrowSchema>,
    num_rows: usize,
    payload_bytes_per_row: usize,
) -> RecordBatch {
    let ids: Vec<i64> = (0..num_rows as i64).collect();
    let payload = "x".repeat(payload_bytes_per_row);
    let messages: Vec<Option<&str>> = vec![Some(payload.as_str()); num_rows];
    create_test_record_batch(schema, ids, messages)
}

/// Deserialise Arrow IPC stream bytes back into a [`RecordBatch`].
pub fn ipc_bytes_to_record_batch(bytes: &bytes::Bytes) -> RecordBatch {
    let mut reader = arrow_ipc::reader::StreamReader::try_new(Cursor::new(bytes.as_ref()), None)
        .expect("valid IPC stream");
    reader.next().expect("one batch").expect("no error")
}

/// Setup tracing for tests.
pub fn setup_tracing() {
    SETUP.call_once(|| {
        let _ = tracing_subscriber::fmt()
            .with_writer(std::io::stdout)
            .with_env_filter(
                EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
            )
            .try_init()
            .ok();
    });
}

/// Test callback implementation for tracking acknowledgments and errors.
#[derive(Debug)]
pub struct TestCallback {
    acks: Arc<Mutex<Vec<i64>>>,
    errors: Arc<Mutex<Vec<(i64, String)>>>,
}

impl TestCallback {
    pub fn new() -> Self {
        Self {
            acks: Arc::new(Mutex::new(Vec::new())),
            errors: Arc::new(Mutex::new(Vec::new())),
        }
    }

    pub fn get_acks(&self) -> Vec<i64> {
        self.acks.lock().unwrap().clone()
    }

    pub fn get_errors(&self) -> Vec<(i64, String)> {
        self.errors.lock().unwrap().clone()
    }
}

impl AckCallback for TestCallback {
    fn on_ack(&self, offset_id: i64) {
        self.acks.lock().unwrap().push(offset_id);
    }

    fn on_error(&self, offset_id: i64, error_message: &str) {
        self.errors
            .lock()
            .unwrap()
            .push((offset_id, error_message.to_string()));
    }
}
