//! Automatic dictionary encoding of plain string and binary columns (Beta).
//!
//! The first connection of a stream sends the caller's schema, because the schema goes out before
//! any data. While it sends, the stream samples the first admitted rows: copies of their string
//! and binary columns, and the wire bytes of the whole rows sent plain. Each later connection
//! (server rotation or recovery) can choose a plan from that sample: it dictionary-encodes the
//! top-level `Utf8`, `LargeUtf8`, `Binary`, and `LargeBinary` columns that repeat, if that saves
//! at least [`MIN_SAVING_PERCENT`] on the wire with the stream's codec. The
//! saving is projected over as many rows as the previous connection carried: the steady-state
//! bytes of the held-out half of the sample, plus the full dictionaries that a new connection
//! sends once. A plan does not change during a connection. When even the steady-state bytes do
//! not save enough, the stream turns automatic encoding off and frees the sample; when only the
//! full dictionaries make the plan too costly, later connections try again, up to
//! [`MAX_PLANS`] of them.
//!
//! Each selected column keeps one dictionary for the whole stream. New values go at the end, so
//! with `Delta` a batch sends only its new values, and each new connection first sends the full
//! dictionaries. With `Resend`, the IPC writer would send a grown dictionary in full again, so
//! each batch gets its own. All dictionaries of a stream share one byte budget for their values
//! and offsets. A dictionary that would make them exceed it starts again from the values of the
//! current batch, which the IPC writer sends as a replacement. After [`MAX_RESETS`] restarts, the
//! column gets a new dictionary for each batch, and the next connection sends it plain again; so
//! does a column whose batch alone is over the budget.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

use arrow_array::builder::GenericByteBuilder;
use arrow_array::cast::AsArray;
use arrow_array::types::{
    BinaryType, ByteArrayType, Int32Type, LargeBinaryType, LargeUtf8Type, Utf8Type,
};
use arrow_array::UInt32Array;
use arrow_array::{Array, ArrayRef, DictionaryArray, GenericByteArray, Int32Array, RecordBatch};
use arrow_ipc::writer::{DictionaryTracker, IpcDataGenerator, IpcWriteContext, IpcWriteOptions};
use arrow_schema::{ArrowError, DataType, Field, Schema, SchemaRef};
use arrow_select::take::take;

use tracing::info;

use super::batch::stream_ipc_write_options;
use super::connection::{flight_dictionary_handling, generated_dictionary_handling};
use super::options::{
    ArrowCompression, ArrowDictionaryHandling, ArrowStreamConfigurationOptions,
    AutoDictionaryOptions,
};

/// The sample a plan is chosen from ends at whichever of these limits it reaches first. The
/// bytes are those of the copied string and binary columns. A small sample misses columns whose
/// distinct values level off, and tiny batches would fill a batch limit with few rows.
const SAMPLE_BATCHES: usize = 100;
const SAMPLE_ROWS: usize = 10_000;
const SAMPLE_BYTES: usize = 8 * 1024 * 1024;
/// A column is a candidate when at most this share of its non-null values are distinct.
const MAX_DISTINCT_PERCENT: usize = 10;
/// A plan is used only when it makes the held-out sample at least this much smaller.
const MIN_SAVING_PERCENT: usize = 5;
/// Connections that open after a plan which only a longer connection would pay for; after this
/// many, the stream frees the sample and stays plain. Failed connection attempts do not count.
const MAX_PLANS: usize = 3;
/// The most values one generated dictionary holds.
const MAX_ENTRIES_PER_FIELD: usize = 65_536;
/// Plain bytes of the dictionary-encoded columns per wire batch. The Flight encoder splits batches
/// by their size in memory, which for a dictionary column is its keys and its dictionary, not the
/// plain values that the server expands it to.
const MAX_PLAIN_BYTES_PER_WIRE_BATCH: usize = 2 * 1024 * 1024;
/// The message size that the Flight encoder aims for.
const FLIGHT_MESSAGE_BYTES: usize = 2 * 1024 * 1024;
/// IPC bytes of the rows of one admitted batch that the sample measures, and so takes: the
/// stream encodes them once on the ingest path. With IPC compression, these bytes are compressed.
const MAX_SAMPLED_BYTES_PER_BATCH: usize = 32 * 1024 * 1024;
/// The gRPC prefix of each message: a compressed flag and a 4-byte length.
const GRPC_MESSAGE_PREFIX_BYTES: usize = 5;
/// The zstd level that tonic uses for gRPC message compression.
const GRPC_ZSTD_LEVEL: i32 = 3;
/// Dictionary restarts after which a column gets a dictionary per batch, and plain columns from
/// the next connection on.
const MAX_RESETS: u32 = 2;

/// Per-stream state of automatic dictionary encoding, shared by the stream's connections.
pub(super) struct AutoDictionary {
    schema: SchemaRef,
    /// Indices of the columns that may get dictionaries, ascending.
    eligible: Vec<usize>,
    /// The IPC options and codec of the stream's connections, for wire sizes.
    ipc_options: IpcWriteOptions,
    whole_message_zstd: bool,
    max_dictionary_bytes: usize,
    /// With `Resend`, the IPC writer sends a grown dictionary in full again, so each batch gets
    /// its own dictionary.
    dictionaries_per_batch: bool,
    progress: Mutex<Progress>,
}

struct Progress {
    state: State,
    /// Rows admitted since the last connection opened. The next connection is expected to carry
    /// about as many.
    rows_since_connection: u64,
}

impl Progress {
    fn encoding(&self) -> Option<Arc<ConnectionEncoding>> {
        match &self.state {
            State::Planned(encoding) => Some(Arc::clone(encoding)),
            State::Sampling(_) | State::Planning | State::Off => None,
        }
    }
}

enum State {
    /// The first admitted rows. Once the sample is complete, each new connection tries a plan
    /// from it.
    Sampling(Sample),
    /// A connection chooses a plan from the complete sample, without the lock.
    Planning,
    /// The current plan and the stream-wide dictionaries of its columns.
    Planned(Arc<ConnectionEncoding>),
    /// Plain columns for the rest of the stream.
    Off,
}

#[derive(Default)]
struct Sample {
    batches: Vec<SampledBatch>,
    rows: usize,
    /// Bytes of the copied columns.
    bytes: usize,
    /// Connections that opened after a plan from this sample.
    plans: usize,
    /// A plan was tried for the connection that is opening.
    tried: bool,
}

/// The first rows of an admitted batch.
struct SampledBatch {
    /// Copies of the columns that may get dictionaries, in the order of
    /// [`AutoDictionary::eligible`].
    columns: Vec<ArrayRef>,
    /// The rows and the plain wire bytes, with all columns, of each measured part.
    parts: Vec<(usize, usize)>,
}

impl SampledBatch {
    /// Plain wire bytes of the rows from `start` on: exact at the ends of the measured parts,
    /// and in proportion to the rows inside a part.
    fn plain_wire_bytes_from(&self, start: usize) -> f64 {
        let (mut part_start, mut bytes) = (0, 0.0);
        for &(rows, wire_bytes) in &self.parts {
            let part_end = part_start + rows;
            if part_end > start {
                let rows_from = part_end - start.max(part_start);
                bytes += wire_bytes as f64 * rows_from as f64 / rows as f64;
            }
            part_start = part_end;
        }
        bytes
    }
}

impl Sample {
    fn is_complete(&self) -> bool {
        self.batches.len() >= SAMPLE_BATCHES
            || self.rows >= SAMPLE_ROWS
            || self.bytes >= SAMPLE_BYTES
    }
}

impl AutoDictionary {
    /// `None` when there is nothing to do: no eligible column; caller-built dictionaries that
    /// `Hydrate` expands, which the Flight encoder cannot combine with generated dictionaries
    /// because it applies one policy to all columns; or no recovery, because a plan starts at a
    /// reconnect.
    pub(super) fn new(
        schema: &SchemaRef,
        auto: &AutoDictionaryOptions,
        options: &ArrowStreamConfigurationOptions,
    ) -> Option<Self> {
        let eligible: Vec<usize> = schema
            .fields()
            .iter()
            .enumerate()
            .filter(|(_, field)| is_eligible(field.data_type()))
            .map(|(index, _)| index)
            .collect();
        let hydrates_caller_dictionaries = options.dictionary_handling
            == ArrowDictionaryHandling::Hydrate
            && schema
                .fields()
                .iter()
                .any(|field| contains_dictionary(field.data_type()));
        if eligible.is_empty() || hydrates_caller_dictionaries || !options.recovery {
            return None;
        }
        let handling = generated_dictionary_handling(options.dictionary_handling);
        let (_, ipc_options) =
            flight_dictionary_handling(handling, stream_ipc_write_options(options).ok()?);
        Some(Self {
            schema: Arc::clone(schema),
            eligible,
            ipc_options,
            whole_message_zstd: options.compression == ArrowCompression::GrpcZstd,
            max_dictionary_bytes: auto.max_dictionary_bytes,
            dictionaries_per_batch: handling == ArrowDictionaryHandling::Resend,
            progress: Mutex::new(Progress {
                state: State::Sampling(Sample::default()),
                rows_since_connection: 0,
            }),
        })
    }

    /// Counts an admitted batch, and samples its first rows while the sample is not complete.
    pub(super) fn observe(&self, batch: &RecordBatch) {
        let mut progress = self.lock_progress();
        progress.rows_since_connection += batch.num_rows() as u64;
        let State::Sampling(sample) = &mut progress.state else {
            return;
        };
        if sample.is_complete() || batch.num_rows() == 0 {
            return;
        }
        match self.sample_rows(
            batch,
            SAMPLE_ROWS - sample.rows,
            SAMPLE_BYTES - sample.bytes,
        ) {
            Ok(sampled) => {
                sample.rows += sampled.columns[0].len();
                sample.bytes += sampled
                    .columns
                    .iter()
                    .map(|column| column.get_array_memory_size())
                    .sum::<usize>();
                sample.batches.push(sampled);
            }
            Err(_) => progress.state = State::Off,
        }
    }

    /// The first rows of `batch`, at most `max_rows` and at least one, whose eligible columns
    /// take at most `max_bytes`, and of those at most the rows that fill about
    /// [`MAX_SAMPLED_BYTES_PER_BATCH`] IPC bytes. Only the eligible columns are copied, so the
    /// sample does not keep the caller's buffers alive; the other columns count only in the wire
    /// bytes of the rows.
    fn sample_rows(
        &self,
        batch: &RecordBatch,
        max_rows: usize,
        max_bytes: usize,
    ) -> Result<SampledBatch, ArrowError> {
        let rows = self.leading_rows_within(batch, batch.num_rows().min(max_rows), max_bytes);
        let parts = self.measure_plain_parts(&batch.slice(0, rows))?;
        let rows: usize = parts.iter().map(|&(rows, _)| rows).sum();
        let indices = UInt32Array::from_iter_values(0..rows as u32);
        let columns = self
            .eligible
            .iter()
            .map(|&column| take(batch.column(column).as_ref(), &indices, None))
            .collect::<Result<_, _>>()?;
        Ok(SampledBatch { columns, parts })
    }

    /// The most leading rows of `batch`, from 1 to `max_rows`, whose eligible columns take at
    /// most `max_bytes`. The prefix sizes of string and binary columns are exact, so uneven rows
    /// cannot make the copy larger.
    fn leading_rows_within(&self, batch: &RecordBatch, max_rows: usize, max_bytes: usize) -> usize {
        let bytes = |rows: usize| -> usize {
            self.eligible
                .iter()
                .map(|&column| plain_bytes(&batch.column(column).slice(0, rows)))
                .sum()
        };
        if bytes(max_rows) <= max_bytes {
            return max_rows;
        }
        let (mut fits, mut too_many) = (1, max_rows);
        while too_many - fits > 1 {
            let middle = fits + (too_many - fits) / 2;
            if bytes(middle) <= max_bytes {
                fits = middle;
            } else {
                too_many = middle;
            }
        }
        fits
    }

    /// The leading rows of `rows` sent plain, in parts of about the size of the messages that the
    /// Flight encoder sends: the rows and wire bytes of each part, until about
    /// [`MAX_SAMPLED_BYTES_PER_BATCH`] IPC bytes. At least one part.
    fn measure_plain_parts(&self, rows: &RecordBatch) -> Result<Vec<(usize, usize)>, ArrowError> {
        let mut meter = WireMeter::new(&self.schema, &self.ipc_options, self.whole_message_zstd);
        // The first part comes from the size in memory, which a slice of a larger batch can
        // overstate; each later part comes from the IPC bytes of the part before.
        let estimated_bytes: usize = rows.columns().iter().map(plain_bytes).sum();
        let mut part_rows = rows_within(FLIGHT_MESSAGE_BYTES, estimated_bytes, rows.num_rows());
        let (mut start, mut ipc_bytes, mut parts) = (0, 0, Vec::new());
        while start < rows.num_rows() && ipc_bytes < MAX_SAMPLED_BYTES_PER_BATCH {
            let part = rows.slice(start, part_rows.min(rows.num_rows() - start));
            let sizes = meter.encode(&part)?;
            parts.push((part.num_rows(), sizes.dictionaries + sizes.record));
            ipc_bytes += sizes.ipc;
            start += part.num_rows();
            part_rows = rows_within(FLIGHT_MESSAGE_BYTES, sizes.ipc, part.num_rows());
        }
        Ok(parts)
    }

    /// The encoding of a new connection, or `None` to send the caller's schema. Tries a plan
    /// once the sample is complete; later connections drop columns whose dictionaries kept
    /// growing.
    pub(super) fn connection_encoding(&self) -> Option<Arc<ConnectionEncoding>> {
        let (sample, expected_rows) = {
            let mut progress = self.lock_progress();
            match std::mem::replace(&mut progress.state, State::Planning) {
                State::Sampling(sample) if sample.is_complete() => {
                    (sample, progress.rows_since_connection)
                }
                State::Planned(encoding) => {
                    progress.state = encoding
                        .without_demoted_columns(&self.schema)
                        .map_or(State::Off, State::Planned);
                    return progress.encoding();
                }
                state => {
                    progress.state = state;
                    return None;
                }
            }
        };
        // A plan encodes the sample several times, so ingestion does not wait for the lock.
        let plan = self.plan(&sample.batches, expected_rows);
        let mut progress = self.lock_progress();
        progress.state = match plan {
            Some(Plan::Use(encoding)) => {
                info!(target: super::LOG_TARGET,
                    columns = encoding.columns.len(),
                    "Automatic dictionary encoding starts with this connection"
                );
                State::Planned(Arc::new(encoding))
            }
            Some(Plan::RetryLater) => State::Sampling(Sample {
                tried: true,
                ..sample
            }),
            None => stay_plain(),
        };
        progress.encoding()
    }

    /// Starts counting the rows of a connection that has opened, and counts the plan that was
    /// tried for it.
    pub(super) fn connected(&self) {
        let mut progress = self.lock_progress();
        progress.rows_since_connection = 0;
        let State::Sampling(sample) = &mut progress.state else {
            return;
        };
        if std::mem::take(&mut sample.tried) {
            sample.plans += 1;
            if sample.plans >= MAX_PLANS {
                progress.state = stay_plain();
            }
        }
    }

    fn lock_progress(&self) -> std::sync::MutexGuard<'_, Progress> {
        self.progress
            .lock()
            .expect("auto dictionary state lock poisoned")
    }

    /// Plain columns for the rest of the stream, for example after the server rejected the
    /// dictionary schema.
    pub(super) fn turn_off(&self) {
        self.lock_progress().state = State::Off;
    }
}

/// Plain columns for the rest of the stream, because no plan is worth it.
fn stay_plain() -> State {
    info!(target: super::LOG_TARGET,
        "Automatic dictionary encoding found no plan worth it; the stream keeps plain columns"
    );
    State::Off
}

/// The wire schema of one plan and the stream-wide dictionaries of its columns.
pub(super) struct ConnectionEncoding {
    schema: SchemaRef,
    /// Indices of the dictionary-encoded columns, ascending.
    columns: Vec<usize>,
    max_dictionary_bytes: usize,
    dictionaries: Mutex<Vec<Box<dyn ColumnDictionary>>>,
}

impl ConnectionEncoding {
    fn new(
        schema: &Schema,
        columns: Vec<usize>,
        max_dictionary_bytes: usize,
        per_batch: bool,
    ) -> Self {
        let dictionaries = columns
            .iter()
            .map(|&column| new_column_dictionary(schema.field(column).data_type(), per_batch))
            .collect();
        Self::with_dictionaries(schema, columns, max_dictionary_bytes, dictionaries)
    }

    fn with_dictionaries(
        schema: &Schema,
        columns: Vec<usize>,
        max_dictionary_bytes: usize,
        dictionaries: Vec<Box<dyn ColumnDictionary>>,
    ) -> Self {
        let fields: Vec<Field> = schema
            .fields()
            .iter()
            .enumerate()
            .map(|(index, field)| {
                if columns.contains(&index) {
                    dictionary_field(field)
                } else {
                    field.as_ref().clone()
                }
            })
            .collect();
        Self {
            schema: Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone())),
            columns,
            max_dictionary_bytes,
            dictionaries: Mutex::new(dictionaries),
        }
    }

    /// The schema the connection sends.
    pub(super) fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    /// The batch in wire form: the planned columns dictionary-encoded, cut into parts whose
    /// plain size stays near the Flight message target.
    pub(super) fn encode(&self, batch: &RecordBatch) -> Result<Vec<RecordBatch>, ArrowError> {
        let mut dictionaries = self
            .dictionaries
            .lock()
            .expect("auto dictionary lock poisoned");
        if dictionaries.len() != self.columns.len() {
            // A later connection took the dictionaries for its plan. This connection was
            // abandoned, and must not send plain columns under its dictionary schema.
            return Err(ArrowError::InvalidArgumentError(
                "the dictionary plan of this connection was replaced".to_string(),
            ));
        }
        split_by_plain_size(batch, &self.columns, MAX_PLAIN_BYTES_PER_WIRE_BATCH)
            .into_iter()
            .map(|part| {
                // Dictionaries per batch hold nothing between parts, but share the budget
                // within one.
                let mut used: usize = dictionaries
                    .iter()
                    .map(|dictionary| dictionary.bytes())
                    .sum();
                let mut columns = part.columns().to_vec();
                for (&column, dictionary) in self.columns.iter().zip(dictionaries.iter_mut()) {
                    let own = dictionary.bytes();
                    let available = self.max_dictionary_bytes.saturating_sub(used - own);
                    let (encoded, bytes) =
                        dictionary.encode(part.column(column).as_ref(), available)?;
                    columns[column] = encoded;
                    used = used - own + bytes;
                }
                RecordBatch::try_new(self.part_schema(&part, &columns), columns)
            })
            .collect()
    }

    /// The wire schema, or, for a batch whose nested field names, metadata, or nullability
    /// differ from the stream schema, which the stream accepts and sends plain unchanged, a
    /// schema with the columns' own types.
    fn part_schema(&self, part: &RecordBatch, columns: &[ArrayRef]) -> SchemaRef {
        if columns
            .iter()
            .zip(self.schema.fields())
            .all(|(column, field)| column.data_type() == field.data_type())
        {
            return Arc::clone(&self.schema);
        }
        let fields: Vec<Field> = part
            .schema()
            .fields()
            .iter()
            .zip(columns)
            .map(|(field, column)| {
                field
                    .as_ref()
                    .clone()
                    .with_data_type(column.data_type().clone())
            })
            .collect();
        Arc::new(Schema::new_with_metadata(
            fields,
            part.schema().metadata().clone(),
        ))
    }

    /// This plan without the columns that should go back to plain, keeping the other columns'
    /// dictionaries. `None` when no column is left.
    fn without_demoted_columns(self: &Arc<Self>, schema: &Schema) -> Option<Arc<Self>> {
        let mut dictionaries = self
            .dictionaries
            .lock()
            .expect("auto dictionary lock poisoned");
        if !dictionaries
            .iter()
            .any(|dictionary| dictionary.should_demote())
        {
            return Some(Arc::clone(self));
        }
        let (columns, kept): (Vec<usize>, Vec<Box<dyn ColumnDictionary>>) = self
            .columns
            .iter()
            .copied()
            .zip(std::mem::take(&mut *dictionaries))
            .filter(|(_, dictionary)| !dictionary.should_demote())
            .unzip();
        (!columns.is_empty()).then(|| {
            Arc::new(Self::with_dictionaries(
                schema,
                columns,
                self.max_dictionary_bytes,
                kept,
            ))
        })
    }
}

/// One generated dictionary that grows across the batches and connections of a stream.
trait ColumnDictionary: Send {
    /// The column as keys into this dictionary, which may hold at most `max_bytes` of values and
    /// offsets, and the bytes of the dictionary that the keys use. The dictionary starts with the
    /// values that the previous batch's dictionary had, unless it restarted.
    fn encode(
        &mut self,
        column: &dyn Array,
        max_bytes: usize,
    ) -> Result<(ArrayRef, usize), ArrowError>;

    /// Bytes of the values and offsets that the dictionary holds.
    fn bytes(&self) -> usize;

    /// Whether the column should go back to plain at the next connection.
    fn should_demote(&self) -> bool;
}

struct ByteDictionary<T: ByteArrayType> {
    keys_by_value: HashMap<Box<[u8]>, i32>,
    /// All values, in the order they were added.
    values: GenericByteBuilder<T>,
    /// `values` as an array; `None` after a value was added.
    snapshot: Option<ArrayRef>,
    bytes: usize,
    resets: u32,
    /// A new dictionary for each batch: after [`MAX_RESETS`] restarts, or when one batch alone
    /// was over the budget. The column goes back to plain at the next connection.
    per_batch: bool,
    /// A new dictionary for each batch from the start, for `Resend`.
    always_per_batch: bool,
}

impl<T: ByteArrayType> ByteDictionary<T>
where
    T::Native: AsRef<[u8]>,
{
    fn new(always_per_batch: bool) -> Self {
        Self {
            keys_by_value: HashMap::new(),
            values: GenericByteBuilder::new(),
            snapshot: None,
            bytes: 0,
            resets: 0,
            per_batch: false,
            always_per_batch,
        }
    }

    /// Bytes that a value takes in the dictionary: its bytes and its offset.
    fn entry_bytes(value: &[u8]) -> usize {
        value.len() + std::mem::size_of::<T::Offset>()
    }

    /// Whether `column` adds values that take the dictionary past [`MAX_ENTRIES_PER_FIELD`] or
    /// `max_bytes`. Counts the new values only when all values of the column could.
    fn outgrown_by(&self, column: &GenericByteArray<T>, max_bytes: usize) -> bool {
        let exceeds = |(entries, bytes): (usize, usize)| {
            entries > 0
                && (self.keys_by_value.len() + entries > MAX_ENTRIES_PER_FIELD
                    || self.bytes + bytes > max_bytes)
        };
        let entries = column.len() - column.null_count();
        let all_values = (
            entries,
            column.offsets().lengths().sum::<usize>() + entries * std::mem::size_of::<T::Offset>(),
        );
        exceeds(all_values) && exceeds(self.added_by(column))
    }

    /// Entries and bytes that `column` would add.
    fn added_by(&self, column: &GenericByteArray<T>) -> (usize, usize) {
        let mut added = HashSet::new();
        let mut bytes = 0;
        for value in column.iter().flatten() {
            let value: &[u8] = value.as_ref();
            if !self.keys_by_value.contains_key(value) && added.insert(value) {
                bytes += Self::entry_bytes(value);
            }
        }
        (added.len(), bytes)
    }

    fn clear(&mut self) {
        self.keys_by_value.clear();
        self.values = GenericByteBuilder::new();
        self.snapshot = None;
        self.bytes = 0;
    }

    fn key(&mut self, value: &T::Native) -> i32 {
        let bytes: &[u8] = value.as_ref();
        if let Some(&key) = self.keys_by_value.get(bytes) {
            return key;
        }
        let key = i32::try_from(self.keys_by_value.len()).expect("dictionary keys fit in i32");
        self.values.append_value(value);
        self.keys_by_value.insert(bytes.into(), key);
        self.bytes += Self::entry_bytes(bytes);
        self.snapshot = None;
        key
    }
}

impl<T: ByteArrayType> ColumnDictionary for ByteDictionary<T>
where
    T::Native: AsRef<[u8]>,
{
    fn encode(
        &mut self,
        column: &dyn Array,
        max_bytes: usize,
    ) -> Result<(ArrayRef, usize), ArrowError> {
        let column = column.as_bytes_opt::<T>().ok_or_else(|| {
            ArrowError::InvalidArgumentError(format!(
                "a {} dictionary cannot encode a {} column",
                T::DATA_TYPE,
                column.data_type()
            ))
        })?;
        if self.always_per_batch {
            self.clear();
            // A batch alone over the budget goes back to plain at the next connection.
            self.per_batch |= self.outgrown_by(column, max_bytes);
        } else if self.per_batch || self.outgrown_by(column, max_bytes) {
            if !self.per_batch {
                self.resets += 1;
                self.per_batch = self.resets >= MAX_RESETS;
            }
            self.clear();
            if self.outgrown_by(column, max_bytes) {
                self.per_batch = true;
            }
        }
        let keys: Int32Array = column
            .iter()
            .map(|value| value.map(|value| self.key(value)))
            .collect();
        let values = match &self.snapshot {
            Some(values) => Arc::clone(values),
            None => {
                let values: ArrayRef = Arc::new(self.values.finish_cloned());
                self.snapshot = Some(Arc::clone(&values));
                values
            }
        };
        let encoded = DictionaryArray::<Int32Type>::try_new(keys, values)?;
        let bytes = self.bytes;
        // A dictionary per batch keeps nothing for the next batch, so the other columns of the
        // stream keep their budget.
        if self.per_batch || self.always_per_batch {
            self.clear();
        }
        Ok((Arc::new(encoded), bytes))
    }

    fn bytes(&self) -> usize {
        self.bytes
    }

    fn should_demote(&self) -> bool {
        self.per_batch
    }
}

fn new_column_dictionary(data_type: &DataType, per_batch: bool) -> Box<dyn ColumnDictionary> {
    match data_type {
        DataType::Utf8 => Box::new(ByteDictionary::<Utf8Type>::new(per_batch)),
        DataType::LargeUtf8 => Box::new(ByteDictionary::<LargeUtf8Type>::new(per_batch)),
        DataType::Binary => Box::new(ByteDictionary::<BinaryType>::new(per_batch)),
        DataType::LargeBinary => Box::new(ByteDictionary::<LargeBinaryType>::new(per_batch)),
        other => unreachable!("plans select only string and binary columns, not {other}"),
    }
}

fn is_eligible(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Binary | DataType::LargeBinary
    )
}

fn contains_dictionary(data_type: &DataType) -> bool {
    match data_type {
        DataType::Dictionary(_, _) => true,
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::FixedSizeList(field, _)
        | DataType::ListView(field)
        | DataType::LargeListView(field)
        | DataType::Map(field, _) => contains_dictionary(field.data_type()),
        DataType::Struct(fields) => fields
            .iter()
            .any(|field| contains_dictionary(field.data_type())),
        DataType::Union(fields, _) => fields
            .iter()
            .any(|(_, field)| contains_dictionary(field.data_type())),
        DataType::RunEndEncoded(_, values) => contains_dictionary(values.data_type()),
        _ => false,
    }
}

fn dictionary_field(field: &Field) -> Field {
    Field::new(
        field.name(),
        DataType::Dictionary(
            Box::new(DataType::Int32),
            Box::new(field.data_type().clone()),
        ),
        field.is_nullable(),
    )
    .with_metadata(field.metadata().clone())
}

/// `batch` cut into parts of equal row counts in which `columns` take at most about `max_bytes`
/// plain. Only the columns that get dictionaries count: the Flight encoder splits the parts again
/// by their size in memory, as for plain streams. Counting the other columns here could also split
/// slices of large batches far too often, because a sliced list or map reports all of its child
/// values.
fn split_by_plain_size(
    batch: &RecordBatch,
    columns: &[usize],
    max_bytes: usize,
) -> Vec<RecordBatch> {
    let rows = batch.num_rows();
    let bytes: usize = columns
        .iter()
        .map(|&column| plain_bytes(batch.column(column)))
        .sum();
    let parts = ceil_div(bytes, max_bytes.max(1)).clamp(1, rows.max(1));
    if parts == 1 {
        return vec![batch.clone()];
    }
    let rows_per_part = ceil_div(rows, parts);
    (0..rows)
        .step_by(rows_per_part)
        .map(|start| batch.slice(start, rows_per_part.min(rows - start)))
        .collect()
}

/// Bytes of the values of `column`; exact for slices of string and binary columns.
fn plain_bytes(column: &ArrayRef) -> usize {
    column
        .to_data()
        .get_slice_memory_size()
        .unwrap_or_else(|_| column.get_array_memory_size())
}

/// Rows of `bytes / rows` bytes each that fit in about `max_bytes`; at least one.
fn rows_within(max_bytes: usize, bytes: usize, rows: usize) -> usize {
    (max_bytes / ceil_div(bytes, rows.max(1)).max(1)).max(1)
}

/// `value / divisor`, rounded up, without overflow; `usize::div_ceil` is newer than the
/// declared MSRV.
fn ceil_div(value: usize, divisor: usize) -> usize {
    value / divisor + usize::from(value % divisor != 0)
}

/// A column of the profile half of the sample that may be worth a dictionary.
struct Candidate {
    column: usize,
    dictionary_bytes: usize,
    saved_bytes: usize,
}

impl Candidate {
    fn measure(column: usize, profile: &[RecordBatch]) -> Option<Self> {
        let rows: usize = profile.iter().map(RecordBatch::num_rows).sum();
        let max_distinct = rows * MAX_DISTINCT_PERCENT / 100;
        let mut distinct: HashSet<&[u8]> = HashSet::new();
        let (mut non_null, mut value_bytes) = (0, 0);
        for batch in profile {
            for value in byte_values(batch.column(column).as_ref()).flatten() {
                non_null += 1;
                value_bytes += value.len();
                if distinct.insert(value) && distinct.len() > max_distinct {
                    return None;
                }
            }
        }
        if non_null == 0 || distinct.len() * 100 > non_null * MAX_DISTINCT_PERCENT {
            return None;
        }
        let offset_width = match profile.first()?.column(column).data_type() {
            DataType::LargeUtf8 | DataType::LargeBinary => 8,
            _ => 4,
        };
        let dictionary_bytes: usize = distinct
            .iter()
            .map(|value| value.len() + offset_width)
            .sum();
        // Plain sends an offset and the value for every row; a dictionary sends a 4-byte key
        // per row and each distinct value once.
        let plain = value_bytes + rows * offset_width;
        let encoded = rows * 4 + dictionary_bytes;
        let saved_bytes = plain.saturating_sub(encoded);
        (saved_bytes > 0).then_some(Self {
            column,
            dictionary_bytes,
            saved_bytes,
        })
    }

    fn saved_per_dictionary_byte(&self) -> f64 {
        self.saved_bytes as f64 / self.dictionary_bytes.max(1) as f64
    }
}

fn byte_values(column: &dyn Array) -> Box<dyn Iterator<Item = Option<&[u8]>> + '_> {
    match column.data_type() {
        DataType::Utf8 => Box::new(
            column
                .as_string::<i32>()
                .iter()
                .map(|v| v.map(str::as_bytes)),
        ),
        DataType::LargeUtf8 => Box::new(
            column
                .as_string::<i64>()
                .iter()
                .map(|v| v.map(str::as_bytes)),
        ),
        DataType::Binary => Box::new(column.as_binary::<i32>().iter()),
        DataType::LargeBinary => Box::new(column.as_binary::<i64>().iter()),
        _ => Box::new(std::iter::empty()),
    }
}

/// The outcome of a plan that the sample can give.
enum Plan {
    Use(ConnectionEncoding),
    /// The plan saves enough per row, but not over `expected_rows` once the full dictionaries
    /// are paid for; a longer connection may pay for them.
    RetryLater,
}

impl AutoDictionary {
    /// Chooses the columns to dictionary-encode, or `None` when the sample cannot give a plan:
    /// the candidates of the first half of the sample that fit the budget, if they save at least
    /// [`MIN_SAVING_PERCENT`] on the wire over `expected_rows`. The saving uses the steady-state
    /// bytes of the second half, after the dictionaries saw the first half, plus the full
    /// dictionaries that a new connection sends once. The planned columns are measured alone,
    /// plain and encoded; the other columns go out unchanged.
    fn plan(&self, sample: &[SampledBatch], expected_rows: u64) -> Option<Plan> {
        let eligible_schema = Arc::new(self.schema.project(&self.eligible).ok()?);
        let batches: Vec<RecordBatch> = sample
            .iter()
            .map(|sampled| {
                RecordBatch::try_new(Arc::clone(&eligible_schema), sampled.columns.clone())
            })
            .collect::<Result<_, _>>()
            .ok()?;
        let (profile, held_out, held_out_wire_bytes) = split_in_halves(sample, &batches)?;
        let profile = profile.as_slice();
        let held_out = held_out.as_slice();
        let mut candidates: Vec<Candidate> = (0..self.eligible.len())
            .filter_map(|column| Candidate::measure(column, profile))
            .collect();
        candidates.sort_by(|a, b| {
            b.saved_per_dictionary_byte()
                .total_cmp(&a.saved_per_dictionary_byte())
        });
        let mut planned = Vec::new();
        let mut dictionary_bytes = 0;
        for candidate in candidates {
            if dictionary_bytes + candidate.dictionary_bytes <= self.max_dictionary_bytes {
                dictionary_bytes += candidate.dictionary_bytes;
                planned.push(candidate.column);
            }
        }
        if planned.is_empty() {
            return None;
        }
        planned.sort_unstable();

        let planned_schema = Arc::new(eligible_schema.project(&planned).ok()?);
        let project = |batch: &RecordBatch| batch.project(&planned).ok();
        let mut plain = WireMeter::new(&planned_schema, &self.ipc_options, self.whole_message_zstd);
        let mut planned_plain_bytes = 0;
        for batch in held_out {
            planned_plain_bytes += plain.message_bytes(&project(batch)?).ok()?;
        }
        let trial = ConnectionEncoding::new(
            &planned_schema,
            (0..planned.len()).collect(),
            self.max_dictionary_bytes,
            self.dictionaries_per_batch,
        );
        let mut encoded = WireMeter::new(&trial.schema, &self.ipc_options, self.whole_message_zstd);
        for batch in profile {
            for part in trial.encode(&project(batch)?).ok()? {
                encoded.message_bytes(&part).ok()?;
            }
        }
        let (mut planned_encoded_bytes, mut last) = (0, None);
        for batch in held_out {
            for part in trial.encode(&project(batch)?).ok()? {
                planned_encoded_bytes += encoded.message_bytes(&part).ok()?;
                last = Some(part);
            }
        }
        let full_dictionaries =
            WireMeter::new(&trial.schema, &self.ipc_options, self.whole_message_zstd)
                .dictionary_bytes(&last?)
                .ok()?;

        let saves_enough =
            |plain: f64, encoded: f64| encoded * 100.0 <= plain * (100 - MIN_SAVING_PERCENT) as f64;
        let steady_bytes =
            held_out_wire_bytes - planned_plain_bytes as f64 + planned_encoded_bytes as f64;
        if !saves_enough(held_out_wire_bytes, steady_bytes) {
            return None;
        }
        let held_out_rows = held_out.iter().map(RecordBatch::num_rows).sum::<usize>() as f64;
        let rows = (expected_rows as f64).max(held_out_rows);
        let plain_total = held_out_wire_bytes / held_out_rows * rows;
        let encoded_total = steady_bytes / held_out_rows * rows + full_dictionaries as f64;
        if !saves_enough(plain_total, encoded_total) {
            return Some(Plan::RetryLater);
        }
        let columns = planned
            .iter()
            .map(|&column| self.eligible[column])
            .collect();
        Some(Plan::Use(ConnectionEncoding::new(
            &self.schema,
            columns,
            self.max_dictionary_bytes,
            self.dictionaries_per_batch,
        )))
    }
}

/// `batches`, the copied columns of `sample`, cut at their middle row into a profile half and a
/// held-out half, with the plain wire bytes of the held-out half. A batch across the middle splits
/// by rows, and so do its measured wire bytes, so that one large or one small batch cannot leave
/// a half with few rows. `None` for fewer than two rows.
fn split_in_halves(
    sample: &[SampledBatch],
    batches: &[RecordBatch],
) -> Option<(Vec<RecordBatch>, Vec<RecordBatch>, f64)> {
    let middle = batches.iter().map(RecordBatch::num_rows).sum::<usize>() / 2;
    if middle == 0 {
        return None;
    }
    let (mut profile, mut held_out, mut held_out_wire_bytes) = (Vec::new(), Vec::new(), 0.0);
    let mut start = 0;
    for (sampled, batch) in sample.iter().zip(batches) {
        let rows = batch.num_rows();
        let in_profile = middle.saturating_sub(start).min(rows);
        if in_profile > 0 {
            profile.push(batch.slice(0, in_profile));
        }
        if in_profile < rows {
            held_out.push(batch.slice(in_profile, rows - in_profile));
            held_out_wire_bytes += sampled.plain_wire_bytes_from(in_profile);
        }
        start += rows;
    }
    Some((profile, held_out, held_out_wire_bytes))
}

/// Bytes that the messages of one Flight request take on the wire: each IPC message with its gRPC
/// prefix, compressed as a whole with `whole_message_zstd`. The schema message is not counted.
struct WireMeter<'a> {
    options: &'a IpcWriteOptions,
    whole_message_zstd: bool,
    generator: IpcDataGenerator,
    tracker: DictionaryTracker,
    context: IpcWriteContext,
}

/// Sizes of the messages of one batch.
struct MessageSizes {
    /// Wire bytes of the dictionary messages.
    dictionaries: usize,
    /// Wire bytes of the record batch message.
    record: usize,
    /// Bytes of all the messages before whole-message compression.
    ipc: usize,
}

impl<'a> WireMeter<'a> {
    fn new(schema: &Schema, options: &'a IpcWriteOptions, whole_message_zstd: bool) -> Self {
        let generator = IpcDataGenerator::default();
        let mut tracker = DictionaryTracker::new(false);
        // Registers the dictionary fields of the schema, as the schema message does.
        generator.schema_to_bytes_with_dictionary_tracker(schema, &mut tracker, options);
        Self {
            options,
            whole_message_zstd,
            generator,
            tracker,
            context: IpcWriteContext::default(),
        }
    }

    /// Bytes of the dictionary and record batch messages of `batch`.
    fn message_bytes(&mut self, batch: &RecordBatch) -> Result<usize, ArrowError> {
        let sizes = self.encode(batch)?;
        Ok(sizes.dictionaries + sizes.record)
    }

    /// Bytes of the dictionary messages of `batch` alone.
    fn dictionary_bytes(&mut self, batch: &RecordBatch) -> Result<usize, ArrowError> {
        Ok(self.encode(batch)?.dictionaries)
    }

    fn encode(&mut self, batch: &RecordBatch) -> Result<MessageSizes, ArrowError> {
        let (dictionaries, record) =
            self.generator
                .encode(batch, &mut self.tracker, self.options, &mut self.context)?;
        let mut sizes = MessageSizes {
            dictionaries: 0,
            record: self.wire_bytes(&record.ipc_message, &record.arrow_data)?,
            ipc: record.ipc_message.len() + record.arrow_data.len(),
        };
        for message in &dictionaries {
            sizes.dictionaries += self.wire_bytes(&message.ipc_message, &message.arrow_data)?;
            sizes.ipc += message.ipc_message.len() + message.arrow_data.len();
        }
        Ok(sizes)
    }

    fn wire_bytes(&self, header: &[u8], body: &[u8]) -> Result<usize, ArrowError> {
        let bytes = if self.whole_message_zstd {
            let message = [header, body].concat();
            zstd::bulk::compress(&message, GRPC_ZSTD_LEVEL)
                .map_err(|error| ArrowError::ExternalError(Box::new(error)))?
                .len()
        } else {
            header.len() + body.len()
        };
        Ok(GRPC_MESSAGE_PREFIX_BYTES + bytes)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::cast::AsArray;
    use arrow_array::types::Int32Type;
    use arrow_array::{
        Array, ArrayAccessor, ArrayRef, BinaryArray, DictionaryArray, Int64Array, LargeStringArray,
        ListArray, RecordBatch, RecordBatchOptions, StringArray,
    };
    use arrow_ipc::writer::{
        DictionaryHandling, DictionaryTracker, IpcDataGenerator, IpcWriteContext, IpcWriteOptions,
    };
    use arrow_ipc::MetadataVersion;
    use arrow_schema::{DataType, Field, Schema, SchemaRef};

    use super::{
        split_by_plain_size, AutoDictionary, ByteDictionary, ColumnDictionary, ConnectionEncoding,
        State, Utf8Type, WireMeter, MAX_PLAIN_BYTES_PER_WIRE_BATCH, MAX_RESETS, SAMPLE_BATCHES,
        SAMPLE_BYTES,
    };
    use crate::{
        ArrowCompression, ArrowDictionaryHandling, ArrowStreamConfigurationOptions,
        AutoDictionaryOptions,
    };

    fn ipc_options() -> IpcWriteOptions {
        IpcWriteOptions::try_new(8, false, MetadataVersion::V5)
            .expect("valid IPC options")
            .try_with_compression(Some(arrow_ipc::CompressionType::ZSTD))
            .expect("zstd is enabled")
            .with_dictionary_handling(DictionaryHandling::Delta)
    }

    fn stream_options(
        compression: ArrowCompression,
        dictionary_handling: ArrowDictionaryHandling,
    ) -> ArrowStreamConfigurationOptions {
        ArrowStreamConfigurationOptions {
            compression,
            dictionary_handling,
            ..ArrowStreamConfigurationOptions::default()
        }
    }

    fn schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("service", DataType::Utf8, true),
            Field::new("message", DataType::Utf8, false),
        ]))
    }

    /// Rows with five services and a unique message per row.
    fn batch(schema: &SchemaRef, start: i64, rows: i64) -> RecordBatch {
        let ids: Vec<i64> = (start..start + rows).collect();
        let services: Vec<Option<String>> = ids
            .iter()
            .map(|id| (id % 7 != 0).then(|| format!("service-{}", id % 5)))
            .collect();
        let messages: Vec<String> = ids
            .iter()
            .map(|id| format!("request {id} finished after {} ms", id * 37 % 1000))
            .collect();
        RecordBatch::try_new(
            Arc::clone(schema),
            vec![
                Arc::new(Int64Array::from(ids)),
                Arc::new(StringArray::from(services)),
                Arc::new(StringArray::from(messages)),
            ],
        )
        .expect("valid batch")
    }

    /// A 64-bit mix (splitmix64), for text that zstd cannot shrink much.
    fn mix(value: i64) -> u64 {
        let mut z = (value as u64).wrapping_add(0x9E37_79B9_7F4A_7C15);
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn sampled(schema: &SchemaRef) -> AutoDictionary {
        let auto = AutoDictionary::new(
            schema,
            &AutoDictionaryOptions::default(),
            &stream_options(ArrowCompression::IpcZstd, ArrowDictionaryHandling::Hydrate),
        )
        .expect("the schema has string columns");
        for index in 0..SAMPLE_BATCHES as i64 {
            auto.observe(&batch(schema, index * 1000, 1000));
        }
        auto
    }

    fn strings(column: &ArrayRef) -> Vec<Option<String>> {
        match column.data_type() {
            DataType::Dictionary(_, _) => column
                .as_dictionary::<Int32Type>()
                .downcast_dict::<StringArray>()
                .expect("Utf8 values")
                .into_iter()
                .map(|value| value.map(str::to_string))
                .collect(),
            _ => column
                .as_string::<i32>()
                .iter()
                .map(|value| value.map(str::to_string))
                .collect(),
        }
    }

    #[test]
    fn plans_repeating_columns_and_leaves_unique_ones_plain() {
        let schema = schema();
        let auto = sampled(&schema);
        let encoding = auto
            .connection_encoding()
            .expect("the service column repeats");
        let wire = encoding.schema();
        assert!(matches!(
            wire.field(1).data_type(),
            DataType::Dictionary(_, _)
        ));
        assert_eq!(wire.field(2).data_type(), &DataType::Utf8);
        assert_eq!(wire.field(0).data_type(), &DataType::Int64);

        let input = batch(&schema, 50_000, 100);
        let output = encoding.encode(&input).expect("encodes");
        assert_eq!(output.len(), 1);
        assert_eq!(strings(output[0].column(1)), strings(input.column(1)));
        assert_eq!(output[0].column(2), input.column(2));
    }

    #[test]
    fn samples_of_wide_rows_stay_near_the_byte_limit() {
        let schema: SchemaRef = Arc::new(Schema::new(vec![Field::new(
            "payload",
            DataType::Utf8,
            false,
        )]));
        let auto = AutoDictionary::new(
            &schema,
            &AutoDictionaryOptions::default(),
            &stream_options(ArrowCompression::IpcZstd, ArrowDictionaryHandling::Delta),
        )
        .expect("the schema has a string column");
        // 10,000 rows of 4 KiB: 40 MiB, five times the sample limit.
        let payloads: Vec<String> = (0..10_000).map(|i| format!("{i:>4096}")).collect();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(StringArray::from(payloads))],
        )
        .expect("valid batch");
        auto.observe(&batch);
        let progress = auto.progress.lock().expect("lock");
        let State::Sampling(sample) = &progress.state else {
            panic!("the stream still samples");
        };
        assert!(
            sample.bytes <= SAMPLE_BYTES + 16 * 1024,
            "{} bytes",
            sample.bytes
        );
        assert!(sample.rows >= 2000, "{} rows", sample.rows);
    }

    #[test]
    fn samples_copy_only_the_columns_that_may_get_dictionaries() {
        // 8 KiB of integers per row, about 16 MiB per batch, next to a repeating string.
        let lists = ListArray::from_iter_primitive::<Int32Type, _, _>(
            (0..2000).map(|row| Some((0..2048).map(move |value| Some(row + value)))),
        );
        let schema: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("service", DataType::Utf8, false),
            Field::new("values", lists.data_type().clone(), true),
        ]));
        let services: Vec<String> = (0..2000).map(|i| format!("service-{}", i % 5)).collect();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(StringArray::from(services)), Arc::new(lists)],
        )
        .expect("valid batch");
        let auto = AutoDictionary::new(
            &schema,
            &AutoDictionaryOptions::default(),
            &stream_options(ArrowCompression::IpcZstd, ArrowDictionaryHandling::Hydrate),
        )
        .expect("the schema has a string column");
        auto.observe(&batch);
        {
            let progress = auto.progress.lock().expect("lock");
            let State::Sampling(sample) = &progress.state else {
                panic!("the stream still samples");
            };
            assert_eq!(sample.rows, 2000);
            assert!(sample.bytes < 64 * 1024, "{} bytes", sample.bytes);
        }
        for _ in 1..SAMPLE_BATCHES {
            auto.observe(&batch);
        }
        let encoding = auto
            .connection_encoding()
            .expect("the service column repeats");
        assert!(matches!(
            encoding.schema().field(0).data_type(),
            DataType::Dictionary(_, _)
        ));
        assert_eq!(
            encoding.schema().field(1).data_type(),
            schema.field(1).data_type()
        );
    }

    #[test]
    fn plain_wire_bytes_are_measured_in_message_sized_parts() {
        let lists = ListArray::from_iter_primitive::<Int32Type, _, _>(
            (0..2000).map(|row| Some((0..2048).map(move |value| Some(row + value)))),
        );
        let schema: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("service", DataType::Utf8, false),
            Field::new("values", lists.data_type().clone(), true),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from(vec!["a"; 2000])),
                Arc::new(lists),
            ],
        )
        .expect("valid batch");
        let auto = AutoDictionary::new(
            &schema,
            &AutoDictionaryOptions::default(),
            &stream_options(
                ArrowCompression::Uncompressed,
                ArrowDictionaryHandling::Hydrate,
            ),
        )
        .expect("the schema has a string column");
        let whole = WireMeter::new(&schema, &auto.ipc_options, false)
            .message_bytes(&batch)
            .expect("encodes");
        let in_parts: usize = auto
            .measure_plain_parts(&batch)
            .expect("encodes")
            .iter()
            .map(|&(_, bytes)| bytes)
            .sum();
        // About 16 MiB in parts of about 2 MiB: the same values with a few more headers.
        assert!(
            in_parts > whole && in_parts < whole + whole / 100,
            "{in_parts} bytes in parts, {whole} as one message"
        );
    }

    #[test]
    fn samples_split_at_their_middle_row() {
        let schema: SchemaRef = Arc::new(Schema::new(vec![Field::new(
            "service",
            DataType::Utf8,
            false,
        )]));
        let sampled = |rows: usize, plain_wire_bytes: usize| {
            let column: ArrayRef = Arc::new(StringArray::from(vec!["a"; rows]));
            (
                super::SampledBatch {
                    columns: vec![Arc::clone(&column)],
                    parts: vec![(rows, plain_wire_bytes)],
                },
                RecordBatch::try_new(Arc::clone(&schema), vec![column]).expect("valid batch"),
            )
        };
        // A large first batch and a tiny one: the halves are not the two batches.
        let (sample, batches): (Vec<_>, Vec<_>) = [sampled(9_990, 99_900), sampled(10, 1_000)]
            .into_iter()
            .unzip();
        let (profile, held_out, held_out_wire_bytes) =
            super::split_in_halves(&sample, &batches).expect("halves");
        let rows =
            |batches: &[RecordBatch]| batches.iter().map(RecordBatch::num_rows).sum::<usize>();
        assert_eq!((rows(&profile), rows(&held_out)), (5_000, 5_000));
        assert_eq!(held_out.len(), 2);
        assert!((held_out_wire_bytes - (49_900.0 + 1_000.0)).abs() < 1.0);
        // Equal batches split between batches.
        let (sample, batches): (Vec<_>, Vec<_>) = (0..4).map(|_| sampled(100, 500)).unzip();
        let (profile, held_out, held_out_wire_bytes) =
            super::split_in_halves(&sample, &batches).expect("halves");
        assert_eq!((profile.len(), held_out.len()), (2, 2));
        assert!((held_out_wire_bytes - 1_000.0).abs() < 1.0);
        assert!(super::split_in_halves(&sample[..0], &batches[..0]).is_none());
    }

    #[test]
    fn plans_from_one_large_batch() {
        let schema = schema();
        let auto = AutoDictionary::new(
            &schema,
            &AutoDictionaryOptions::default(),
            &stream_options(ArrowCompression::IpcZstd, ArrowDictionaryHandling::Hydrate),
        )
        .expect("the schema has string columns");
        auto.observe(&batch(&schema, 0, 20_000));
        let encoding = auto
            .connection_encoding()
            .expect("the service column repeats");
        assert!(matches!(
            encoding.schema().field(1).data_type(),
            DataType::Dictionary(_, _)
        ));
    }

    #[test]
    fn stays_plain_until_the_sample_is_complete() {
        let schema = schema();
        let auto = AutoDictionary::new(
            &schema,
            &AutoDictionaryOptions::default(),
            &stream_options(ArrowCompression::IpcZstd, ArrowDictionaryHandling::Hydrate),
        )
        .expect("the schema has string columns");
        auto.observe(&batch(&schema, 0, 100));
        assert!(auto.connection_encoding().is_none());
    }

    #[test]
    fn stays_plain_when_the_plan_saves_too_little() {
        // One-letter services save less than 5 % next to unique messages that compress badly.
        let schema = schema();
        let auto = AutoDictionary::new(
            &schema,
            &AutoDictionaryOptions::default(),
            &stream_options(ArrowCompression::IpcZstd, ArrowDictionaryHandling::Hydrate),
        )
        .expect("the schema has string columns");
        for index in 0..SAMPLE_BATCHES as i64 {
            let ids: Vec<i64> = (index * 1000..index * 1000 + 1000).collect();
            let services: Vec<&str> = ids.iter().map(|id| ["a", "b"][(id % 2) as usize]).collect();
            let messages: Vec<String> = ids
                .iter()
                .map(|&id| {
                    (0..8)
                        .map(|part| format!("{:016x}", mix(id * 8 + part)))
                        .collect()
                })
                .collect();
            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int64Array::from(ids)),
                    Arc::new(StringArray::from(services)),
                    Arc::new(StringArray::from(messages)),
                ],
            )
            .expect("valid batch");
            auto.observe(&batch);
        }
        assert!(auto.connection_encoding().is_none());
        // No later connection could do better with this sample, so it is gone.
        assert!(matches!(
            auto.progress.lock().expect("lock").state,
            State::Off
        ));
    }

    /// A sample whose first half has 100 long values that the second half never uses, so the
    /// full dictionaries cost more than a short connection saves.
    fn sampled_long_then_short() -> AutoDictionary {
        let schema: SchemaRef = Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Utf8,
            false,
        )]));
        let auto = AutoDictionary::new(
            &schema,
            &AutoDictionaryOptions::default(),
            &stream_options(
                ArrowCompression::Uncompressed,
                ArrowDictionaryHandling::Hydrate,
            ),
        )
        .expect("the schema has a string column");
        let long: Vec<String> = (0..1000).map(|i| format!("{:>1000}", i % 100)).collect();
        // Ten batches of 1,000 rows complete the sample by rows.
        for index in 0..10 {
            let values = if index < 5 {
                StringArray::from(long.clone())
            } else {
                StringArray::from(vec!["x"; 1000])
            };
            auto.observe(
                &RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(values)])
                    .expect("valid batch"),
            );
        }
        auto
    }

    #[test]
    fn plans_that_need_a_longer_connection_are_tried_again() {
        let auto = sampled_long_then_short();
        assert!(auto.connection_encoding().is_none());
        assert!(matches!(
            auto.progress.lock().expect("lock").state,
            State::Sampling(_)
        ));
        // A connection that did not open leaves the count of rows as it was.
        assert_eq!(
            auto.progress.lock().expect("lock").rows_since_connection,
            10_000
        );
        auto.connected();
        assert_eq!(auto.progress.lock().expect("lock").rows_since_connection, 0);
        auto.progress.lock().expect("lock").rows_since_connection = 100_000_000;
        assert!(auto.connection_encoding().is_some());
    }

    #[test]
    fn plans_that_never_pay_for_their_dictionaries_are_given_up() {
        let auto = sampled_long_then_short();
        let state = |auto: &AutoDictionary| match auto.progress.lock().expect("lock").state {
            State::Sampling(_) => "sampling",
            State::Off => "off",
            State::Planning | State::Planned(_) => "other",
        };
        // Failed connection attempts do not count.
        for _ in 0..5 {
            assert!(auto.connection_encoding().is_none());
        }
        // Three connections that open try a plan, as `MAX_PLANS` says.
        for expected in ["sampling", "sampling", "off"] {
            assert!(auto.connection_encoding().is_none());
            auto.connected();
            assert_eq!(state(&auto), expected);
        }
    }

    #[test]
    fn small_batches_fill_a_sample_that_finds_repeating_columns() {
        // Ten 10-row batches would leave 50 profile rows, too few for six distinct values.
        let schema: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("handler", DataType::Utf8, false),
        ]));
        let auto = AutoDictionary::new(
            &schema,
            &AutoDictionaryOptions::default(),
            &stream_options(
                ArrowCompression::Uncompressed,
                ArrowDictionaryHandling::Hydrate,
            ),
        )
        .expect("the schema has a string column");
        for index in 0..SAMPLE_BATCHES as i64 {
            let ids: Vec<i64> = (index * 10..index * 10 + 10).collect();
            let handlers: Vec<String> = ids
                .iter()
                .map(|id| format!("checkout-request-handler-{}", id % 6))
                .collect();
            auto.observe(
                &RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![
                        Arc::new(Int64Array::from(ids)),
                        Arc::new(StringArray::from(handlers)),
                    ],
                )
                .expect("valid batch"),
            );
        }
        let encoding = auto
            .connection_encoding()
            .expect("the handler column repeats");
        assert!(matches!(
            encoding.schema().field(1).data_type(),
            DataType::Dictionary(_, _)
        ));
    }

    #[test]
    fn is_off_without_recovery() {
        let mut options =
            stream_options(ArrowCompression::IpcZstd, ArrowDictionaryHandling::Hydrate);
        options.recovery = false;
        assert!(
            AutoDictionary::new(&schema(), &AutoDictionaryOptions::default(), &options).is_none()
        );
    }

    #[test]
    fn resend_gets_a_dictionary_per_batch() {
        let schema: SchemaRef = Arc::new(Schema::new(vec![Field::new(
            "service",
            DataType::Utf8,
            false,
        )]));
        let auto = AutoDictionary::new(
            &schema,
            &AutoDictionaryOptions::default(),
            &stream_options(ArrowCompression::IpcZstd, ArrowDictionaryHandling::Resend),
        )
        .expect("the schema has a string column");
        assert!(auto.dictionaries_per_batch);
        // With `Resend`, a grown dictionary would go out in full for each new value.
        let encoding = ConnectionEncoding::new(&schema, vec![0], 1024, true);
        let batch = |values: Vec<&str>| {
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(StringArray::from(values))],
            )
            .expect("valid batch")
        };
        encoding
            .encode(&batch(vec!["a", "b", "a"]))
            .expect("encodes");
        let second = &encoding.encode(&batch(vec!["c", "a"])).expect("encodes")[0];
        assert_eq!(
            strings(second.column(0).as_dictionary::<Int32Type>().values()),
            vec![Some("c".to_string()), Some("a".to_string())]
        );
    }

    #[test]
    fn resend_plans_get_dictionaries_per_batch() {
        let schema = schema();
        let auto = AutoDictionary::new(
            &schema,
            &AutoDictionaryOptions::default(),
            &stream_options(ArrowCompression::IpcZstd, ArrowDictionaryHandling::Resend),
        )
        .expect("the schema has string columns");
        for index in 0..SAMPLE_BATCHES as i64 {
            auto.observe(&batch(&schema, index * 1000, 1000));
        }
        let encoding = auto
            .connection_encoding()
            .expect("the service column repeats");
        encoding
            .encode(&batch(&schema, 50_000, 100))
            .expect("encodes");
        let mut later = batch(&schema, 60_000, 3);
        later = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::clone(later.column(0)),
                Arc::new(StringArray::from(vec!["service-new"; 3])),
                Arc::clone(later.column(2)),
            ],
        )
        .expect("valid batch");
        let second = &encoding.encode(&later).expect("encodes")[0];
        assert_eq!(
            strings(second.column(1).as_dictionary::<Int32Type>().values()),
            vec![Some("service-new".to_string())]
        );
    }

    #[test]
    fn resend_dictionaries_share_the_budget_within_a_batch() {
        let schema: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("first", DataType::Utf8, false),
            Field::new("second", DataType::Utf8, false),
        ]));
        // 16 bytes for the first column leave 4 of 20 for the second, which needs 8.
        let encoding = ConnectionEncoding::new(&schema, vec![0, 1], 20, true);
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from(vec!["aaaa", "bbbb"])),
                Arc::new(StringArray::from(vec!["cccc", "cccc"])),
            ],
        )
        .expect("valid batch");
        encoding.encode(&batch).expect("encodes");
        let dictionaries = encoding.dictionaries.lock().expect("lock");
        assert!(!dictionaries[0].should_demote());
        assert!(dictionaries[1].should_demote());
    }

    #[test]
    fn replaced_plans_stop_their_connection() {
        let schema: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("first", DataType::Utf8, false),
            Field::new("second", DataType::Utf8, false),
        ]));
        let encoding = Arc::new(ConnectionEncoding::new(&schema, vec![0, 1], 20, false));
        let batch = |second: Vec<&str>| {
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(StringArray::from(vec!["a"; second.len()])),
                    Arc::new(StringArray::from(second)),
                ],
            )
            .expect("valid batch")
        };
        // The second column outgrows the budget twice and goes back to plain.
        for values in [vec!["bbbbbbbb"], vec!["cccccccc"], vec!["dddddddd"]] {
            encoding.encode(&batch(values)).expect("encodes");
        }
        let next = encoding
            .without_demoted_columns(&schema)
            .expect("the first column keeps its dictionary");
        assert_eq!(next.columns, vec![0]);
        // The old connection's body must not send plain columns under its dictionary schema.
        assert!(encoding.encode(&batch(vec!["e"])).is_err());
        next.encode(&batch(vec!["e"]))
            .expect("the new plan encodes");
    }

    #[test]
    fn encodes_batches_whose_nested_fields_differ_from_the_schema() {
        let item = Arc::new(Field::new("item", DataType::Int32, true));
        let schema: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("service", DataType::Utf8, false),
            Field::new("values", DataType::List(item), true),
        ]));
        let lists = |field: Field, value: i32| {
            let (_, offsets, values, nulls) =
                ListArray::from_iter_primitive::<Int32Type, _, _>([Some([Some(value)])])
                    .into_parts();
            ListArray::new(Arc::new(field), offsets, values, nulls)
        };
        // Parquet readers name list items "element", and the stream accepts that.
        let renamed = RecordBatch::try_new_with_options(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from(vec!["a"])),
                Arc::new(lists(Field::new("element", DataType::Int32, true), 1)),
            ],
            &RecordBatchOptions::new().with_match_field_names(false),
        )
        .expect("the stream accepts this batch");
        // Items that cannot be null, under a schema that allows nulls.
        let required = lists(Field::new("item", DataType::Int32, false), 2);
        let narrow = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("service", DataType::Utf8, false),
                Field::new("values", required.data_type().clone(), true),
            ])),
            vec![Arc::new(StringArray::from(vec!["b"])), Arc::new(required)],
        )
        .expect("valid batch")
        .with_schema(Arc::clone(&schema))
        .expect("the stream accepts this batch");
        let encoding = ConnectionEncoding::new(&schema, vec![0], 1024, false);
        for batch in [renamed, narrow] {
            let parts = encoding
                .encode(&batch)
                .expect("encodes as the plain path sends");
            assert_eq!(parts[0].column(1), batch.column(1));
            assert!(matches!(
                parts[0].column(0).data_type(),
                DataType::Dictionary(_, _)
            ));
        }
    }

    #[test]
    fn samples_take_a_bounded_window_of_wide_rows() {
        // 4,000 rows with 10 KiB of integers each, about 40 MiB in all.
        let lists = ListArray::from_iter_primitive::<Int32Type, _, _>(
            (0..4000).map(|row| Some((0..2560).map(move |value| Some(row + value)))),
        );
        let schema: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("service", DataType::Utf8, false),
            Field::new("values", lists.data_type().clone(), true),
        ]));
        let services: Vec<String> = (0..4000).map(|i| format!("service-{}", i % 5)).collect();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(StringArray::from(services)), Arc::new(lists)],
        )
        .expect("valid batch");
        let auto = AutoDictionary::new(
            &schema,
            &AutoDictionaryOptions::default(),
            // Uncompressed, so that the IPC bytes are about the bytes in memory.
            &stream_options(
                ArrowCompression::Uncompressed,
                ArrowDictionaryHandling::Hydrate,
            ),
        )
        .expect("the schema has a string column");
        auto.observe(&batch);
        let progress = auto.progress.lock().expect("lock");
        let State::Sampling(sample) = &progress.state else {
            panic!("the stream still samples");
        };
        assert!((3000..4000).contains(&sample.rows), "{} rows", sample.rows);
    }

    #[test]
    fn samples_of_uneven_rows_stay_near_the_byte_limit() {
        let schema: SchemaRef = Arc::new(Schema::new(vec![Field::new(
            "payload",
            DataType::Utf8,
            false,
        )]));
        let auto = AutoDictionary::new(
            &schema,
            &AutoDictionaryOptions::default(),
            &stream_options(ArrowCompression::IpcZstd, ArrowDictionaryHandling::Delta),
        )
        .expect("the schema has a string column");
        // 200 rows of 64 KiB, then 9,800 rows of 10 bytes: the first rows are far larger than
        // the average row.
        let payloads: Vec<String> = (0..10_000)
            .map(|i| {
                if i < 200 {
                    format!("{i:>65535}")
                } else {
                    format!("{i:>10}")
                }
            })
            .collect();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(StringArray::from(payloads))],
        )
        .expect("valid batch");
        auto.observe(&batch);
        let progress = auto.progress.lock().expect("lock");
        let State::Sampling(sample) = &progress.state else {
            panic!("the stream still samples");
        };
        assert!(
            sample.bytes <= SAMPLE_BYTES + 64 * 1024,
            "{} bytes",
            sample.bytes
        );
        assert!(sample.rows >= 120, "{} rows", sample.rows);
    }

    #[test]
    fn generated_dictionaries_go_out_as_deltas_and_replacements() {
        let schema: SchemaRef = Arc::new(Schema::new(vec![Field::new(
            "service",
            DataType::Utf8,
            false,
        )]));
        // Room for three 1-byte values with their 4-byte offsets.
        let encoding = ConnectionEncoding::new(&schema, vec![0], 15, false);
        let options = ipc_options();
        let generator = IpcDataGenerator::default();
        let mut tracker = DictionaryTracker::new(false);
        generator.schema_to_bytes_with_dictionary_tracker(
            &encoding.schema(),
            &mut tracker,
            &options,
        );
        let mut context = IpcWriteContext::default();
        // The dictionary messages that a batch sends: whether each is a delta, and its values.
        let mut send = |values: Vec<&str>| -> Vec<(bool, i64)> {
            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(StringArray::from(values))],
            )
            .expect("valid batch");
            let part = encoding.encode(&batch).expect("encodes").remove(0);
            let (dictionaries, _) = generator
                .encode(&part, &mut tracker, &options, &mut context)
                .expect("encodes");
            dictionaries
                .iter()
                .map(|message| {
                    let message =
                        arrow_ipc::root_as_message(&message.ipc_message).expect("IPC message");
                    let dictionary = message
                        .header_as_dictionary_batch()
                        .expect("dictionary batch");
                    (
                        dictionary.isDelta(),
                        dictionary.data().expect("dictionary data").length(),
                    )
                })
                .collect()
        };
        assert_eq!(send(vec!["a", "b"]), vec![(false, 2)]);
        assert_eq!(send(vec!["b", "a"]), vec![]);
        assert_eq!(send(vec!["c"]), vec![(true, 1)]);
        // A fourth value would pass the budget, so the dictionary starts again from "d".
        assert_eq!(send(vec!["d"]), vec![(false, 1)]);
    }

    #[test]
    fn is_off_for_caller_dictionaries_that_hydrate_expands() {
        let schema: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("name", DataType::Utf8, false),
            Field::new(
                "category",
                DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
                false,
            ),
        ]));
        let auto = AutoDictionaryOptions::default();
        let hydrate = stream_options(ArrowCompression::IpcZstd, ArrowDictionaryHandling::Hydrate);
        let delta = stream_options(ArrowCompression::IpcZstd, ArrowDictionaryHandling::Delta);
        assert!(AutoDictionary::new(&schema, &auto, &hydrate).is_none());
        assert!(AutoDictionary::new(&schema, &auto, &delta).is_some());
        let numbers: SchemaRef =
            Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        assert!(AutoDictionary::new(&numbers, &auto, &delta).is_none());
    }

    #[test]
    fn dictionaries_grow_at_the_end() {
        let mut dictionary = ByteDictionary::<Utf8Type>::new(false);
        let (first, first_bytes) = dictionary
            .encode(
                &StringArray::from(vec![Some("a"), None, Some("b"), Some("a")]),
                1024,
            )
            .expect("encodes");
        let (second, second_bytes) = dictionary
            .encode(&StringArray::from(vec!["c", "a"]), 1024)
            .expect("encodes");
        // Each value and its 4-byte offset.
        assert_eq!((first_bytes, second_bytes), (10, 15));
        let first = first.as_dictionary::<Int32Type>();
        let second = second.as_dictionary::<Int32Type>();
        assert_eq!(
            first.keys(),
            &arrow_array::Int32Array::from(vec![Some(0), None, Some(1), Some(0)])
        );
        assert_eq!(second.keys(), &arrow_array::Int32Array::from(vec![2, 0]));
        assert_eq!(
            first.values().as_ref(),
            &StringArray::from(vec!["a", "b"]) as &dyn Array
        );
        assert_eq!(
            second.values().as_ref(),
            &StringArray::from(vec!["a", "b", "c"]) as &dyn Array
        );
        assert!(!dictionary.should_demote());
    }

    #[test]
    fn dictionaries_restart_past_the_budget_then_go_per_batch() {
        // Two 2-byte values with their 4-byte offsets fill the budget.
        let mut dictionary = ByteDictionary::<Utf8Type>::new(false);
        let encode = |dictionary: &mut ByteDictionary<Utf8Type>, values: Vec<&str>| {
            let (encoded, _) = dictionary
                .encode(&StringArray::from(values), 12)
                .expect("encodes");
            encoded
                .as_dictionary::<Int32Type>()
                .values()
                .as_string::<i32>()
                .iter()
                .map(|value| value.map(str::to_string))
                .collect::<Vec<_>>()
        };
        let some = |values: &[&str]| -> Vec<Option<String>> {
            values.iter().map(|value| Some(value.to_string())).collect()
        };
        assert_eq!(
            encode(&mut dictionary, vec!["aa", "bb"]),
            some(&["aa", "bb"])
        );
        assert_eq!(encode(&mut dictionary, vec!["cc"]), some(&["cc"]));
        assert!(!dictionary.should_demote());
        assert_eq!(encode(&mut dictionary, vec!["dd"]), some(&["cc", "dd"]));
        assert_eq!(encode(&mut dictionary, vec!["ee"]), some(&["ee"]));
        assert_eq!(dictionary.resets, MAX_RESETS);
        assert!(dictionary.should_demote());
        // From now on, each batch gets its own dictionary.
        assert_eq!(
            encode(&mut dictionary, vec!["ee", "ff"]),
            some(&["ee", "ff"])
        );
        assert_eq!(encode(&mut dictionary, vec!["ff"]), some(&["ff"]));

        let mut oversized = ByteDictionary::<Utf8Type>::new(false);
        oversized
            .encode(&StringArray::from(vec!["much too long"]), 12)
            .expect("encodes");
        assert!(oversized.should_demote());
    }

    #[test]
    fn all_columns_share_one_budget() {
        let schema: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("small", DataType::Utf8, false),
            Field::new("large", DataType::Utf8, false),
        ]));
        let encoding = ConnectionEncoding::new(&schema, vec![0, 1], 20, false);
        let batch = |small: Vec<&str>, large: Vec<&str>| {
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(StringArray::from(small)),
                    Arc::new(StringArray::from(large)),
                ],
            )
            .expect("valid batch")
        };
        let values = |batch: &RecordBatch, column: usize| {
            batch
                .column(column)
                .as_dictionary::<Int32Type>()
                .values()
                .len()
        };
        let first = &encoding
            .encode(&batch(vec!["a", "b"], vec!["cccc", "cccc"]))
            .expect("encodes")[0];
        assert_eq!((values(first, 0), values(first, 1)), (2, 1));
        // With 4-byte offsets, 10 + 8 + 9 bytes would exceed 20, so the large column restarts
        // with its own values.
        let second = &encoding
            .encode(&batch(vec!["a", "a"], vec!["ddddd", "ddddd"]))
            .expect("encodes")[0];
        assert_eq!((values(second, 0), values(second, 1)), (2, 1));
    }

    #[test]
    fn binary_and_large_string_columns_are_supported() {
        let schema: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("payload", DataType::Binary, false),
            Field::new("host", DataType::LargeUtf8, false),
            Field::new("message", DataType::Utf8, false),
        ]));
        let auto = AutoDictionary::new(
            &schema,
            &AutoDictionaryOptions::default(),
            &stream_options(ArrowCompression::GrpcZstd, ArrowDictionaryHandling::Hydrate),
        )
        .expect("the schema has string columns");
        let make = |start: usize| {
            let payloads: Vec<&[u8]> = (start..start + 1000)
                .map(|i| [b"payload-one".as_slice(), b"payload-two"][i % 2])
                .collect();
            let hosts: Vec<String> = (start..start + 1000)
                .map(|i| format!("host-{}", i % 3))
                .collect();
            let messages: Vec<String> = (start..start + 1000)
                .map(|i| format!("message {i}"))
                .collect();
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(BinaryArray::from(payloads)),
                    Arc::new(LargeStringArray::from(hosts)),
                    Arc::new(StringArray::from(messages)),
                ],
            )
            .expect("valid batch")
        };
        for index in 0..SAMPLE_BATCHES {
            auto.observe(&make(index * 1000));
        }
        let encoding = auto.connection_encoding().expect("payload and host repeat");
        let wire = encoding.schema();
        for index in [0, 1] {
            assert!(matches!(
                wire.field(index).data_type(),
                DataType::Dictionary(_, _)
            ));
        }
        assert_eq!(wire.field(2).data_type(), &DataType::Utf8);
        let output = encoding.encode(&make(90_000)).expect("encodes");
        let payloads = output[0].column(0).as_dictionary::<Int32Type>();
        let payloads = payloads
            .downcast_dict::<BinaryArray>()
            .expect("binary values");
        assert_eq!(payloads.value(0), b"payload-one");
        assert_eq!(payloads.value(1), b"payload-two");
    }

    #[test]
    fn demoted_columns_go_back_to_plain_at_the_next_connection() {
        let schema: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Utf8, false),
            Field::new("b", DataType::Utf8, false),
            Field::new("message", DataType::Utf8, false),
        ]));
        let auto = AutoDictionary::new(
            &schema,
            &AutoDictionaryOptions::default().with_max_dictionary_bytes(64),
            &stream_options(ArrowCompression::IpcZstd, ArrowDictionaryHandling::Delta),
        )
        .expect("the schema has string columns");
        let make = |start: usize, b_values: usize| {
            let a: Vec<String> = (start..start + 1000)
                .map(|i| format!("a{}", i % 2))
                .collect();
            let b: Vec<String> = (start..start + 1000)
                .map(|i| format!("b{:06}", i % b_values))
                .collect();
            let message: Vec<String> = (start..start + 1000).map(|i| format!("{i:>60}")).collect();
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(StringArray::from(a)),
                    Arc::new(StringArray::from(b)),
                    Arc::new(StringArray::from(message)),
                ],
            )
            .expect("valid batch")
        };
        for index in 0..SAMPLE_BATCHES {
            auto.observe(&make(index * 1000, 2));
        }
        let first = auto.connection_encoding().expect("both columns repeat");
        assert!(matches!(
            first.schema().field(1).data_type(),
            DataType::Dictionary(_, _)
        ));
        // Column b now gets a new value set in every batch, past its share of 64 bytes.
        for index in 0..3 {
            first
                .encode(&make(index * 1000 + 7, 1000))
                .expect("encodes");
        }
        let next = auto.connection_encoding().expect("column a still repeats");
        assert!(matches!(
            next.schema().field(0).data_type(),
            DataType::Dictionary(_, _)
        ));
        assert_eq!(next.schema().field(1).data_type(), &DataType::Utf8);
        let output = next.encode(&make(10_000, 2)).expect("encodes");
        assert_eq!(output[0].column(1).data_type(), &DataType::Utf8);
    }

    #[test]
    fn splits_batches_by_plain_size_in_row_order() {
        let schema: SchemaRef =
            Arc::new(Schema::new(vec![Field::new("text", DataType::Utf8, false)]));
        let rows: Vec<String> = (0..1000).map(|i| format!("{i:>100}")).collect();
        let batch =
            RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(StringArray::from(rows))])
                .expect("valid batch");
        let parts = split_by_plain_size(&batch, &[0], 30_000);
        assert!(parts.len() >= 4);
        assert_eq!(parts.iter().map(RecordBatch::num_rows).sum::<usize>(), 1000);
        let joined: Vec<&str> = parts
            .iter()
            .flat_map(|part| {
                part.column(0)
                    .as_string::<i32>()
                    .iter()
                    .flatten()
                    .collect::<Vec<_>>()
            })
            .collect();
        let original: Vec<&str> = batch
            .column(0)
            .as_string::<i32>()
            .iter()
            .flatten()
            .collect();
        assert_eq!(joined, original);
        assert_eq!(split_by_plain_size(&batch, &[0], usize::MAX).len(), 1);
    }

    #[test]
    fn splits_count_only_the_dictionary_columns() {
        // Each row of a slice of this list column reports all 2,000,000 child values.
        let lists = ListArray::from_iter_primitive::<Int32Type, _, _>(
            (0..1000).map(|_| Some((0..2000).map(Some))),
        );
        let schema: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("service", DataType::Utf8, false),
            Field::new("values", lists.data_type().clone(), true),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from(vec!["service-1"; 1000])),
                Arc::new(lists),
            ],
        )
        .expect("valid batch");
        let slice = batch.slice(0, 10);
        assert_eq!(
            split_by_plain_size(&slice, &[0], MAX_PLAIN_BYTES_PER_WIRE_BATCH).len(),
            1
        );
    }

    fn env_or(name: &str, default: usize) -> usize {
        std::env::var(name).map_or(default, |value| value.parse().expect("a number"))
    }

    fn sample_is_complete(auto: &AutoDictionary) -> bool {
        match &auto.progress.lock().expect("lock").state {
            State::Sampling(sample) => sample.is_complete(),
            State::Planning | State::Planned(_) | State::Off => true,
        }
    }

    /// `rows_per_message`-row messages from the first `max_rows` rows of an Arrow IPC stream file.
    fn read_messages(path: &str, rows_per_message: usize, max_rows: usize) -> Vec<RecordBatch> {
        let file = std::io::BufReader::new(std::fs::File::open(path).expect("fixture file"));
        let reader = arrow_ipc::reader::StreamReader::try_new(file, None).expect("IPC stream");
        let schema = reader.schema();
        let mut batches = Vec::new();
        let mut rows = 0;
        for batch in reader {
            let batch = batch.expect("valid batch");
            rows += batch.num_rows();
            batches.push(batch);
            if rows >= max_rows {
                break;
            }
        }
        let all = arrow_select::concat::concat_batches(&schema, &batches).expect("concatenates");
        let all = all.slice(0, rows.min(max_rows));
        // Copies, as callers build their batches: a slice of a list or map column reports all
        // of its child values.
        (0..all.num_rows())
            .step_by(rows_per_message)
            .map(|start| {
                let end = (start + rows_per_message).min(all.num_rows());
                let indices = arrow_array::UInt32Array::from_iter_values(start as u32..end as u32);
                arrow_select::take::take_record_batch(&all, &indices).expect("copies")
            })
            .collect()
    }

    /// Wire bytes and client CPU (Arrow IPC encoding and compression, plus the dictionary
    /// encoding) of automatic dictionaries against plain columns, after the sample, for both
    /// codecs. Each file in `ZEROBUS_AUTO_DICTIONARY_FIXTURES` (comma
    /// separated, Arrow IPC stream format) is one stream. Run with
    /// `cargo test --release -p databricks-zerobus-ingest-sdk --features auto-dictionary --lib
    /// auto_dictionary_wire_bench -- --ignored --nocapture`; set `ZEROBUS_AUTO_DICTIONARY_ROWS`
    /// (rows per message, default 1000) and `ZEROBUS_AUTO_DICTIONARY_MAX_ROWS` (per stream,
    /// default 200,000).
    #[test]
    #[ignore = "benchmark; needs ZEROBUS_AUTO_DICTIONARY_FIXTURES"]
    fn auto_dictionary_wire_bench() {
        use std::time::{Duration, Instant};

        use crate::stream::arrow::batch::stream_ipc_write_options;

        let Ok(fixtures) = std::env::var("ZEROBUS_AUTO_DICTIONARY_FIXTURES") else {
            return;
        };
        let rows_per_message = env_or("ZEROBUS_AUTO_DICTIONARY_ROWS", 1000);
        let max_rows = env_or("ZEROBUS_AUTO_DICTIONARY_MAX_ROWS", 200_000);
        let streams: Vec<Vec<RecordBatch>> = fixtures
            .split(',')
            .map(|path| read_messages(path, rows_per_message, max_rows))
            .collect();
        for compression in [ArrowCompression::IpcZstd, ArrowCompression::GrpcZstd] {
            let options = ArrowStreamConfigurationOptions {
                compression,
                ..ArrowStreamConfigurationOptions::default()
            };
            let plain_options = stream_ipc_write_options(&options).expect("valid options");
            let encoded_options = plain_options
                .clone()
                .with_dictionary_handling(DictionaryHandling::Delta);
            let whole_message_zstd = compression == ArrowCompression::GrpcZstd;
            let (mut rows, mut plain_bytes, mut auto_bytes) = (0, 0, 0);
            let (mut planned_streams, mut planned_columns) = (0, 0);
            let (mut encode_time, mut plain_time, mut auto_time) =
                (Duration::ZERO, Duration::ZERO, Duration::ZERO);
            for messages in &streams {
                let schema = messages[0].schema();
                // The first connection carries the first half plain, and goes on until the
                // sample is complete, as a connection of several minutes would; the plan applies
                // to the rest.
                let mut first = messages.len() / 2;
                let encoding =
                    AutoDictionary::new(&schema, &AutoDictionaryOptions::default(), &options)
                        .and_then(|auto| {
                            for message in &messages[..first] {
                                auto.observe(message);
                            }
                            while first < messages.len() && !sample_is_complete(&auto) {
                                auto.observe(&messages[first]);
                                first += 1;
                            }
                            auto.connection_encoding()
                        });
                let later = &messages[first..];
                if later.is_empty() {
                    continue;
                }
                rows += later.iter().map(RecordBatch::num_rows).sum::<usize>();
                let started = Instant::now();
                let mut plain = super::WireMeter::new(&schema, &plain_options, whole_message_zstd);
                let later_plain: usize = later
                    .iter()
                    .map(|m| plain.message_bytes(m).expect("encodes"))
                    .sum();
                let later_plain_time = started.elapsed();
                plain_bytes += later_plain;
                plain_time += later_plain_time;
                match encoding {
                    Some(encoding) => {
                        planned_streams += 1;
                        planned_columns += encoding.columns.len();
                        let started = Instant::now();
                        let mut wire = Vec::new();
                        for message in later {
                            wire.extend(encoding.encode(message).expect("encodes"));
                        }
                        encode_time += started.elapsed();
                        let mut meter = super::WireMeter::new(
                            &encoding.schema(),
                            &encoded_options,
                            whole_message_zstd,
                        );
                        auto_bytes += wire
                            .iter()
                            .map(|batch| meter.message_bytes(batch).expect("encodes"))
                            .sum::<usize>();
                        auto_time += started.elapsed();
                    }
                    None => {
                        auto_bytes += later_plain;
                        auto_time += later_plain_time;
                    }
                }
            }
            println!(
                "{compression:?} {rows_per_message} rows/message: {} streams, {planned_streams} planned, \
                 {:.1} columns per planned stream; bytes/row plain {:.1}, auto {:.1} ({:+.1} %); \
                 client CPU ns/row plain {:.0}, auto {:.0} (dictionary encoding {:.0})",
                streams.len(),
                planned_columns as f64 / planned_streams.max(1) as f64,
                plain_bytes as f64 / rows as f64,
                auto_bytes as f64 / rows as f64,
                100.0 * (auto_bytes as f64 / plain_bytes as f64 - 1.0),
                plain_time.as_nanos() as f64 / rows as f64,
                auto_time.as_nanos() as f64 / rows as f64,
                encode_time.as_nanos() as f64 / rows as f64,
            );
        }
    }

    #[test]
    fn dictionary_arrays_round_trip_through_ipc_with_deltas() {
        let schema = schema();
        let auto = sampled(&schema);
        let encoding = auto
            .connection_encoding()
            .expect("the service column repeats");
        let inputs: Vec<RecordBatch> = (0..3)
            .map(|i| batch(&schema, 70_000 + i * 50, 50))
            .collect();
        let wire: Vec<RecordBatch> = inputs
            .iter()
            .flat_map(|input| encoding.encode(input).expect("encodes"))
            .collect();
        let mut buffer = Vec::new();
        {
            let mut writer = arrow_ipc::writer::StreamWriter::try_new_with_options(
                &mut buffer,
                &encoding.schema(),
                ipc_options(),
            )
            .expect("writer");
            for batch in &wire {
                writer.write(batch).expect("writes");
            }
            writer.finish().expect("finishes");
        }
        let decoded: Vec<RecordBatch> =
            arrow_ipc::reader::StreamReader::try_new(buffer.as_slice(), None)
                .expect("reader")
                .collect::<Result<_, _>>()
                .expect("decodes");
        for (input, output) in inputs.iter().zip(&decoded) {
            assert_eq!(strings(output.column(1)), strings(input.column(1)));
            let keys = output
                .column(1)
                .as_any()
                .downcast_ref::<DictionaryArray<Int32Type>>();
            assert!(keys.is_some());
        }
    }
}
