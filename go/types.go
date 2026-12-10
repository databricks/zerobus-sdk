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
	// Default: 1,000,000
	MaxInflightRequests uint64

	// Enable automatic stream recovery on retryable failures.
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

	// Timeout for each recovery attempt in milliseconds
	// Default: 15000 (15 seconds)
	RecoveryTimeoutMs uint64

	// Base delay between stream creation and recovery retries in milliseconds.
	// Each wait is this value plus random jitter of up to the same amount, so it lies
	// between this value and twice this value. A longer server RetryInfo delay, or a token
	// endpoint's Retry-After after a 408 or 429 (honored up to 60 s), takes the place of
	// this value in both, so a 60 s delay waits 60 to 120 s.
	// Default: 2000 (2 seconds)
	RecoveryBackoffMs uint64

	// Maximum number of recovery retry attempts
	// Default: 4
	RecoveryRetries uint32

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
