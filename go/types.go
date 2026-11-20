package zerobus

import "math"

// RecordType represents the type of records to ingest
type RecordType int32

const (
	// RecordTypeUnspecified indicates no specific record type
	RecordTypeUnspecified RecordType = 0
	// RecordTypeProto indicates Protocol Buffer encoded records
	RecordTypeProto RecordType = 1
	// RecordTypeJson indicates JSON encoded records
	RecordTypeJson RecordType = 2
)

// StreamConfigurationOptions contains configuration options for creating a stream
type StreamConfigurationOptions struct {
	// Maximum number of requests that can be in-flight (pending acknowledgment) at once.
	// Default: 1,000,000. Maximum 576,460,752,303,423,487 on 64-bit targets and lower on
	// 32-bit targets (a larger value fails stream creation with a non-retryable error, and
	// so does a value below the maximum whose memory cannot be reserved; on Linux, the OS
	// can still kill the process later if it overcommits memory).
	MaxInflightRequests uint64

	// Enable automatic reconnects on retryable failures. When CreateRetries is nil,
	// disabling recovery also disables retries on the first open. An explicit
	// CreateRetries still applies to the first open when recovery is disabled.
	// Default: true
	//
	// NOTE: Because false is Go's zero value for bool, setting Recovery = false
	// on a zero-value struct is indistinguishable from "not set" and will be
	// overridden with the default (true). Always start from
	// DefaultStreamConfigurationOptions() before setting Recovery = false:
	//
	//   opts := zerobus.DefaultStreamConfigurationOptions()
	//   opts.Recovery = false
	Recovery bool

	// Timeout for each recovery attempt in milliseconds. It also bounds each first-open
	// attempt, so it applies even with recovery disabled. A headers callback still
	// running at the timeout keeps running; the next attempt waits for it.
	// Default: 15000 (15 seconds)
	RecoveryTimeoutMs uint64

	// Base delay between stream creation and recovery retries in milliseconds.
	// Each wait is this value plus random jitter of up to the same amount, so it lies
	// between this value and twice this value. A longer server RetryInfo delay, or a token
	// endpoint's Retry-After after a 408 or 429 (honored up to 60 s), takes the place of
	// this value in both, so a 60 s delay waits 60 to 120 s.
	// Default: 2000 (2 seconds)
	RecoveryBackoffMs uint64

	// Maximum reconnect retry attempts; also used for the first open when
	// CreateRetries is nil and recovery is enabled. Default: 4.
	RecoveryRetries uint32

	// CreateRetries allows up to this many retries of the first open, independently
	// of recovery. nil (default) uses RecoveryRetries with recovery on, otherwise no
	// retries. RecoveryRetries = 0 uses the default of 4, including for the first
	// open. An explicit CreateRetries of 0 fails fast, including on auth rejection
	// without credential refresh. Reconnects still use RecoveryRetries when recovery
	// is enabled. Each first-open attempt is bounded by RecoveryTimeoutMs, also
	// while a headers callback runs: a callback still running at the timeout keeps
	// running, and the next attempt waits for it. Each retry waits as
	// RecoveryBackoffMs sets; both apply even with recovery disabled.
	// To retry the first open without reconnects, start from
	// DefaultStreamConfigurationOptions() before setting Recovery = false; the
	// zero-value struct would override it.
	CreateRetries *uint32

	// Server acknowledgment timeout in milliseconds
	// Default: 60000 (60 seconds)
	ServerLackOfAckTimeoutMs uint64

	// Flush operation timeout in milliseconds
	// Default: 300000 (5 minutes)
	FlushTimeoutMs uint64

	// Type of record to ingest (Proto, Json, or Unspecified)
	// Default: RecordTypeProto
	RecordType RecordType

	// Maximum time in milliseconds to wait during graceful stream close
	// when server sends a CloseStreamSignal.
	// - nil: Wait for the full server-specified duration (most graceful, default)
	// - 0: Immediate recovery, close stream right away
	// - x: Wait up to min(x, server_duration) milliseconds
	// Default: nil (wait for full server duration)
	StreamPausedMaxWaitTimeMs *uint64

	// Offset of the first record of a new persistent stream, from 0 to 2^62.
	// Only CreatePersistentStream and CreatePersistentStreamWithHeadersProvider
	// honor it. nil keeps the default, which numbers the first record 0. A seed
	// above 0 makes ResumeWatermark() return OffsetIDSeed - 1. Offsets advance per
	// ingest call, not per record: a batch from IngestRecordsOffset takes one offset
	// for all its records. Every other create call, and both resume calls, return an
	// error when it is set, as does a value outside 0 to 2^62.
	// Default: nil
	OffsetIDSeed *int64

	// Receives acknowledgments and errors for ingested records (Beta).
	// Default: nil (no callback; use Flush or WaitForOffset).
	// See AckCallback for when and where it is called.
	AckCallback AckCallback

	// Maximum time in milliseconds that Close waits for pending AckCallback
	// calls before it drops them (Beta).
	// - nil: the SDK default, 5000 (5 seconds). Unlike StreamPausedMaxWaitTimeMs,
	//   nil is not "no limit".
	// - x: wait up to x milliseconds (0 drops them at once)
	// - CallbackWaitForever: wait until every pending callback has run. Take the
	//   address of a variable: forever := zerobus.CallbackWaitForever;
	//   opts.CallbackMaxWaitTimeMs = &forever
	// Has no effect without an AckCallback.
	// Default: nil
	CallbackMaxWaitTimeMs *uint64
}

// CallbackWaitForever, set as StreamConfigurationOptions.CallbackMaxWaitTimeMs,
// makes Close wait for every pending AckCallback call (Beta).
const CallbackWaitForever uint64 = math.MaxUint64

// DefaultStreamConfigurationOptions returns the default configuration options
func DefaultStreamConfigurationOptions() *StreamConfigurationOptions {
	return &StreamConfigurationOptions{
		MaxInflightRequests:      1_000_000,
		Recovery:                 true,
		RecoveryTimeoutMs:        15000,
		RecoveryBackoffMs:        2000,
		RecoveryRetries:          4,
		ServerLackOfAckTimeoutMs: 60000,
		FlushTimeoutMs:           300000,
		RecordType:               RecordTypeProto,
	}
}

// TableProperties contains information about the target table
type TableProperties struct {
	// Fully qualified table name (catalog.schema.table)
	TableName string

	// Protocol buffer descriptor (required for Proto record type, nil for JSON)
	// This should be a serialized prost_types::DescriptorProto
	DescriptorProto []byte
}
