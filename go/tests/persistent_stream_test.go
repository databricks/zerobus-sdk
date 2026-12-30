package tests

import (
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	zerobus "github.com/databricks/zerobus-sdk/go"
)

// persistentEnv is a mock persistent-stream server, a token endpoint, and an SDK
// that points at both.
type persistentEnv struct {
	grpc  *MockZerobusServer
	sdk   *zerobus.ZerobusSdk
	token *MockTokenServer
}

func newPersistentEnv(t *testing.T) *persistentEnv {
	t.Helper()
	mockServer, serverURL, grpcServer, err := StartMockServer()
	if err != nil {
		t.Fatalf("start mock server: %v", err)
	}
	t.Cleanup(grpcServer.Stop)

	tokenMock := NewMockTokenServer()
	t.Cleanup(tokenMock.Close)

	sdk, err := zerobus.NewZerobusSdk(serverURL, tokenMock.URL)
	if err != nil {
		t.Fatalf("create SDK: %v", err)
	}
	t.Cleanup(sdk.Free)
	return &persistentEnv{grpc: mockServer, sdk: sdk, token: tokenMock}
}

// persistentJSONOpts returns JSON options with recovery off. A failed open then
// makes a single attempt, so the tests see the first error.
func persistentJSONOpts() *zerobus.StreamConfigurationOptions {
	opts := zerobus.DefaultStreamConfigurationOptions()
	opts.RecordType = zerobus.RecordTypeJson
	opts.Recovery = false
	return opts
}

func persistentTableProps() zerobus.TableProperties {
	return zerobus.TableProperties{TableName: testTableName}
}

// createPersistent opens a stream with a headers provider, the path that needs
// no OAuth exchange.
func createPersistent(t *testing.T, env *persistentEnv, opts *zerobus.StreamConfigurationOptions) *zerobus.ZerobusPersistentStream {
	t.Helper()
	stream, err := env.sdk.CreatePersistentStreamWithHeadersProvider(
		persistentTableProps(), &TestHeadersProvider{}, opts,
	)
	if err != nil {
		t.Fatalf("create persistent stream: %v", err)
	}
	return stream
}

func TestPersistentCreateIngestFlushClose(t *testing.T) {
	env := newPersistentEnv(t)
	stream := createPersistent(t, env, persistentJSONOpts())

	if stream.StreamID() == "" {
		t.Fatal("StreamID is empty after create")
	}
	if _, ok := stream.ResumeWatermark(); ok {
		t.Fatal("a new stream must have no resume watermark")
	}
	if stream.IsClosed() {
		t.Fatal("a new stream must not be closed")
	}

	offset, err := stream.IngestRecordOffset(`{"id":1}`)
	if err != nil || offset != 0 {
		t.Fatalf("single ingest: offset=%d err=%v; want 0", offset, err)
	}
	batchOffset, err := stream.IngestRecordsOffset([]interface{}{`{"id":2}`, `{"id":3}`})
	if err != nil || batchOffset != 1 {
		t.Fatalf("batch ingest: offset=%d err=%v; want 1 (one offset per batch)", batchOffset, err)
	}
	if err := stream.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	if got, ok := env.grpc.PersistentCommittedOffset(stream.StreamID()); !ok || got != 1 {
		t.Fatalf("committed offset = %d (ok=%v); want 1", got, ok)
	}
	if err := stream.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	if !stream.IsClosed() {
		t.Fatal("stream must report closed after Close")
	}
	if err := stream.Close(); err != nil {
		t.Fatalf("second Close must return nil, got %v", err)
	}
}

func TestPersistentResumeContinuesAtWatermark(t *testing.T) {
	env := newPersistentEnv(t)
	opts := persistentJSONOpts()
	stream := createPersistent(t, env, opts)
	id := stream.StreamID()

	if _, err := stream.IngestRecordOffset(`{"id":1}`); err != nil {
		t.Fatalf("ingest: %v", err)
	}
	if err := stream.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	if err := stream.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	resumed, err := env.sdk.ResumePersistentStreamWithHeadersProvider(
		persistentTableProps(), id, &TestHeadersProvider{}, opts,
	)
	if err != nil {
		t.Fatalf("resume: %v", err)
	}
	defer resumed.Close()

	if resumed.StreamID() != id {
		t.Fatalf("resumed StreamID = %q; want %q", resumed.StreamID(), id)
	}
	watermark, ok := resumed.ResumeWatermark()
	if !ok || watermark != 0 {
		t.Fatalf("ResumeWatermark = %d (ok=%v); want 0", watermark, ok)
	}

	offset, err := resumed.IngestRecordOffset(`{"id":2}`)
	if err != nil || offset != watermark+1 {
		t.Fatalf("resumed ingest: offset=%d err=%v; want %d", offset, err, watermark+1)
	}
	if err := resumed.Flush(); err != nil {
		t.Fatalf("flush resumed: %v", err)
	}
	if got, _ := env.grpc.PersistentCommittedOffset(id); got != 1 {
		t.Fatalf("committed offset after resume = %d; want 1", got)
	}
}

func TestPersistentOAuthCreateAndResume(t *testing.T) {
	env := newPersistentEnv(t)
	opts := persistentJSONOpts()

	stream, err := env.sdk.CreatePersistentStream(persistentTableProps(), "client-id", "client-secret", opts)
	if err != nil {
		t.Fatalf("create with OAuth: %v", err)
	}
	id := stream.StreamID()
	if err := stream.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	if got := env.token.Count(); got == 0 {
		t.Fatal("OAuth create did not call the token endpoint")
	}

	resumed, err := env.sdk.ResumePersistentStream(persistentTableProps(), id, "client-id", "client-secret", opts)
	if err != nil {
		t.Fatalf("resume with OAuth: %v", err)
	}
	defer resumed.Close()
	if resumed.StreamID() != id {
		t.Fatalf("resumed StreamID = %q; want %q", resumed.StreamID(), id)
	}
}

func TestPersistentProtoRecordsAndBatch(t *testing.T) {
	env := newPersistentEnv(t)
	opts := zerobus.DefaultStreamConfigurationOptions()
	opts.Recovery = false
	stream, err := env.sdk.CreatePersistentStreamWithHeadersProvider(
		zerobus.TableProperties{TableName: testTableName, DescriptorProto: CreateTestDescriptorProto()},
		&TestHeadersProvider{},
		opts,
	)
	if err != nil {
		t.Fatalf("create proto persistent stream: %v", err)
	}
	defer stream.Close()

	offset, err := stream.IngestRecordOffset([]byte{0x08, 0x01})
	if err != nil || offset != 0 {
		t.Fatalf("proto ingest: offset=%d err=%v", offset, err)
	}
	batchOffset, err := stream.IngestRecordsOffset([]interface{}{[]byte{0x08, 0x02}, []byte{0x08, 0x03}})
	if err != nil || batchOffset != 1 {
		t.Fatalf("proto batch: offset=%d err=%v; want 1", batchOffset, err)
	}
	// Go passes a NULL pointer for an empty []byte; the FFI must accept it.
	emptyOffset, err := stream.IngestRecordsOffset([]interface{}{[]byte{0x08, 0x04}, []byte{}})
	if err != nil || emptyOffset != 2 {
		t.Fatalf("proto batch with an empty record: offset=%d err=%v; want 2", emptyOffset, err)
	}
	if err := stream.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	if got, _ := env.grpc.PersistentCommittedOffset(stream.StreamID()); got != 2 {
		t.Fatalf("committed offset = %d; want 2", got)
	}
}

func TestPersistentEmptyBatchReturnsNoOffset(t *testing.T) {
	env := newPersistentEnv(t)
	stream := createPersistent(t, env, persistentJSONOpts())
	defer stream.Close()

	offset, err := stream.IngestRecordsOffset(nil)
	if err != nil || offset != -1 {
		t.Fatalf("empty batch: offset=%d err=%v; want -1, nil", offset, err)
	}
}

func TestPersistentInvalidPayloadsAreRejected(t *testing.T) {
	env := newPersistentEnv(t)
	stream := createPersistent(t, env, persistentJSONOpts())
	defer stream.Close()

	if _, err := stream.IngestRecordOffset(42); err == nil {
		t.Fatal("an int payload must be rejected")
	}
	if _, err := stream.IngestRecordsOffset([]interface{}{`{"a":1}`, []byte{0x01}}); err == nil {
		t.Fatal("a mixed-type batch must be rejected")
	}
}

func TestPersistentOperationsAfterCloseFail(t *testing.T) {
	env := newPersistentEnv(t)
	stream := createPersistent(t, env, persistentJSONOpts())
	if err := stream.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	if _, err := stream.IngestRecordOffset(`{"id":9}`); err == nil {
		t.Error("ingest after close must fail")
	}
	if _, err := stream.IngestRecordsOffset([]interface{}{`{"id":9}`}); err == nil {
		t.Error("batch ingest after close must fail")
	}
	if err := stream.Flush(); err == nil {
		t.Error("Flush after close must fail")
	}
	if err := stream.WaitForOffset(0); err == nil {
		t.Error("WaitForOffset after close must fail")
	}
	if !stream.IsClosed() {
		t.Error("IsClosed must be true after close")
	}
}

func TestPersistentMissingStreamIDFailsOpen(t *testing.T) {
	env := newPersistentEnv(t)
	env.grpc.OmitNextPersistentStreamID()

	stream, err := env.sdk.CreatePersistentStreamWithHeadersProvider(
		persistentTableProps(), &TestHeadersProvider{}, persistentJSONOpts(),
	)
	if err == nil {
		stream.Close()
		t.Fatal("create must fail when the server returns no stream ID")
	}
	if stream != nil {
		t.Fatal("a failed create must return a nil stream")
	}
}

func TestPersistentResumeErrors(t *testing.T) {
	env := newPersistentEnv(t)
	opts := persistentJSONOpts()

	t.Run("empty stream ID", func(t *testing.T) {
		_, err := env.sdk.ResumePersistentStreamWithHeadersProvider(
			persistentTableProps(), "", &TestHeadersProvider{}, opts,
		)
		if err == nil || !strings.Contains(err.Error(), "must not be empty") {
			t.Fatalf("err = %v; want an empty-ID error", err)
		}
	})

	t.Run("unknown stream ID", func(t *testing.T) {
		_, err := env.sdk.ResumePersistentStreamWithHeadersProvider(
			persistentTableProps(), "no-such-stream", &TestHeadersProvider{}, opts,
		)
		if err == nil {
			t.Fatal("resume of an unknown stream must fail")
		}
	})
}

func TestPersistentRecordTypeAndOptionErrors(t *testing.T) {
	env := newPersistentEnv(t)

	t.Run("proto without descriptor", func(t *testing.T) {
		opts := zerobus.DefaultStreamConfigurationOptions()
		opts.RecordType = zerobus.RecordTypeProto
		_, err := env.sdk.CreatePersistentStreamWithHeadersProvider(
			persistentTableProps(), &TestHeadersProvider{}, opts,
		)
		if err == nil || !strings.Contains(err.Error(), "Proto descriptor is required") {
			t.Fatalf("err = %v; want a missing-descriptor error", err)
		}
	})

	t.Run("avro is rejected", func(t *testing.T) {
		opts := persistentJSONOpts()
		opts.RecordType = zerobus.RecordType(4)
		_, err := env.sdk.CreatePersistentStreamWithHeadersProvider(
			persistentTableProps(), &TestHeadersProvider{}, opts,
		)
		if err == nil || !strings.Contains(err.Error(), "Avro") {
			t.Fatalf("err = %v; want an Avro error", err)
		}
	})

	t.Run("stream paused wait is ignored", func(t *testing.T) {
		opts := persistentJSONOpts()
		paused := uint64(1000)
		opts.StreamPausedMaxWaitTimeMs = &paused
		stream, err := env.sdk.CreatePersistentStreamWithHeadersProvider(
			persistentTableProps(), &TestHeadersProvider{}, opts,
		)
		if err != nil {
			t.Fatalf("err = %v; want the option to be ignored", err)
		}
		if err := stream.Close(); err != nil {
			t.Fatalf("close: %v", err)
		}
	})
}

func TestPersistentFreedSDKFails(t *testing.T) {
	env := newPersistentEnv(t)
	sdk, err := zerobus.NewZerobusSdk(env.token.URL, env.token.URL)
	if err != nil {
		t.Fatalf("create SDK: %v", err)
	}
	sdk.Free()
	if _, err := sdk.CreatePersistentStream(persistentTableProps(), "a", "b", persistentJSONOpts()); err == nil {
		t.Fatal("create on a freed SDK must fail")
	}
}

// seedOpts returns persistentJSONOpts with OffsetIDSeed set to seed.
func seedOpts(seed int64) *zerobus.StreamConfigurationOptions {
	opts := persistentJSONOpts()
	opts.OffsetIDSeed = &seed
	return opts
}

func TestPersistentOffsetIDSeedNumbersFromSeed(t *testing.T) {
	env := newPersistentEnv(t)
	stream := createPersistent(t, env, seedOpts(5))
	defer stream.Close()

	watermark, ok := stream.ResumeWatermark()
	if !ok || watermark != 4 {
		t.Fatalf("ResumeWatermark = %d (ok=%v); want 4 for seed 5", watermark, ok)
	}

	first, err := stream.IngestRecordOffset(`{"id":1}`)
	if err != nil || first != 5 {
		t.Fatalf("first ingest: offset=%d err=%v; want 5", first, err)
	}
	second, err := stream.IngestRecordOffset(`{"id":2}`)
	if err != nil || second != 6 {
		t.Fatalf("second ingest: offset=%d err=%v; want 6", second, err)
	}
	if err := stream.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	if got, _ := env.grpc.PersistentCommittedOffset(stream.StreamID()); got != 6 {
		t.Fatalf("committed offset = %d; want 6", got)
	}
}

func TestPersistentOffsetIDSeedOnResumeFails(t *testing.T) {
	env := newPersistentEnv(t)
	stream := createPersistent(t, env, persistentJSONOpts())
	id := stream.StreamID()
	if err := stream.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	// Zero is still a seed, so resume rejects it too.
	for _, seed := range []int64{0, 3} {
		_, err := env.sdk.ResumePersistentStreamWithHeadersProvider(
			persistentTableProps(), id, &TestHeadersProvider{}, seedOpts(seed),
		)
		if err == nil || !strings.Contains(err.Error(), "has_offset_id_seed must be false on a resume") {
			t.Fatalf("resume with seed %d: err = %v; want a seed error", seed, err)
		}
	}

	resumed, err := env.sdk.ResumePersistentStreamWithHeadersProvider(
		persistentTableProps(), id, &TestHeadersProvider{}, persistentJSONOpts(),
	)
	if err != nil {
		t.Fatalf("resume without a seed after the failed attempts: %v", err)
	}
	defer resumed.Close()
}

func TestPersistentOffsetIDSeedRejectedForEphemeralStream(t *testing.T) {
	env := newPersistentEnv(t)
	_, err := env.sdk.CreateStreamWithHeadersProvider(
		persistentTableProps(), &TestHeadersProvider{}, seedOpts(5),
	)
	if err == nil || !strings.Contains(err.Error(), "offset_id_seed applies only to persistent streams") {
		t.Fatalf("ephemeral create with a seed: err = %v; want a persistent-only error", err)
	}
}

func TestPersistentOffsetIDSeedSurvivesCrashBeforeFirstCommit(t *testing.T) {
	env := newPersistentEnv(t)
	stream := createPersistent(t, env, seedOpts(5))
	id := stream.StreamID()
	// Close without ingesting: nothing has committed, so the watermark must
	// come from the seed alone.
	if err := stream.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	resumed, err := env.sdk.ResumePersistentStreamWithHeadersProvider(
		persistentTableProps(), id, &TestHeadersProvider{}, persistentJSONOpts(),
	)
	if err != nil {
		t.Fatalf("resume: %v", err)
	}
	defer resumed.Close()

	watermark, ok := resumed.ResumeWatermark()
	if !ok || watermark != 4 {
		t.Fatalf("ResumeWatermark = %d (ok=%v); want 4, seed - 1", watermark, ok)
	}
	offset, err := resumed.IngestRecordOffset(`{"id":1}`)
	if err != nil || offset != 5 {
		t.Fatalf("first ingest after resume: offset=%d err=%v; want 5", offset, err)
	}
}

// TestPersistentStreamDeliversAcks verifies that a persistent stream created with
// an AckCallback delivers each OnAck, in offset order.
func TestPersistentStreamDeliversAcks(t *testing.T) {
	env := newPersistentEnv(t)
	cb := newAckChannelCallback()
	opts := persistentJSONOpts()
	opts.AckCallback = cb

	stream, err := env.sdk.CreatePersistentStreamWithHeadersProvider(
		persistentTableProps(), &TestHeadersProvider{}, opts,
	)
	if err != nil {
		t.Fatalf("create persistent stream: %v", err)
	}
	if _, err := stream.IngestRecordOffset(`{"id":1}`); err != nil {
		t.Fatalf("single ingest: %v", err)
	}
	if _, err := stream.IngestRecordsOffset([]interface{}{`{"id":2}`, `{"id":3}`}); err != nil {
		t.Fatalf("batch ingest: %v", err)
	}
	if err := stream.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	acks := receiveN(t, cb.acks, 2, "OnAck calls")
	if err := stream.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	acks = append(acks, drain(cb.acks)...)
	if want := []int64{0, 1}; len(acks) != len(want) || acks[0] != want[0] || acks[1] != want[1] {
		t.Fatalf("OnAck offsets = %v, want %v", acks, want)
	}
}

// TestPersistentCloseWhileCallbackBlocked: with an OnAck blocked past
// CallbackMaxWaitTimeMs, Close returns, a second Close returns nil at once, and
// no OnAck starts after Close returns.
func TestPersistentCloseWhileCallbackBlocked(t *testing.T) {
	env := newPersistentEnv(t)
	entered, release := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	releaseCallback := func() { releaseOnce.Do(func() { close(release) }) }
	defer releaseCallback()
	var closeReturned atomic.Bool
	var lateCalls atomic.Int32
	var first atomic.Bool
	cb := &nowaitLoopCallback{onAck: func(int64) {
		if closeReturned.Load() {
			lateCalls.Add(1)
		}
		if first.CompareAndSwap(false, true) {
			close(entered)
			<-release
		}
	}}
	opts := persistentJSONOpts()
	opts.AckCallback = cb
	wait := uint64(200)
	opts.CallbackMaxWaitTimeMs = &wait
	stream, err := env.sdk.CreatePersistentStreamWithHeadersProvider(
		persistentTableProps(), &TestHeadersProvider{}, opts,
	)
	if err != nil {
		t.Fatalf("create persistent stream: %v", err)
	}
	if _, err := stream.IngestRecordOffset(`{"id":1}`); err != nil {
		t.Fatalf("ingest: %v", err)
	}
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the OnAck did not start")
	}

	closeDone := make(chan error, 1)
	go func() { closeDone <- stream.Close() }()
	select {
	case <-closeDone:
	case <-time.After(2 * time.Second):
		t.Fatal("Close did not return while the OnAck was blocked past its budget")
	}
	closeReturned.Store(true)
	if err := stream.Close(); err != nil {
		t.Fatalf("second Close = %v, want nil", err)
	}
	releaseCallback()
	time.Sleep(300 * time.Millisecond)
	if n := lateCalls.Load(); n != 0 {
		t.Fatalf("%d OnAck calls started after Close returned", n)
	}
}

// TestPersistentResumeDeliversAcks verifies that a persistent stream resumed with
// an AckCallback delivers OnAck for the records it ingests after the resume.
func TestPersistentResumeDeliversAcks(t *testing.T) {
	env := newPersistentEnv(t)
	opts := persistentJSONOpts()
	first := createPersistent(t, env, opts)
	id := first.StreamID()
	if _, err := first.IngestRecordOffset(`{"id":1}`); err != nil {
		t.Fatalf("ingest: %v", err)
	}
	if err := first.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	if err := first.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	cb := newAckChannelCallback()
	opts = persistentJSONOpts()
	opts.AckCallback = cb
	resumed, err := env.sdk.ResumePersistentStreamWithHeadersProvider(
		persistentTableProps(), id, &TestHeadersProvider{}, opts,
	)
	if err != nil {
		t.Fatalf("resume: %v", err)
	}
	watermark, ok := resumed.ResumeWatermark()
	if !ok {
		t.Fatal("resumed stream has no watermark")
	}
	offset, err := resumed.IngestRecordOffset(`{"id":2}`)
	if err != nil || offset != watermark+1 {
		t.Fatalf("resumed ingest: offset=%d err=%v; want %d", offset, err, watermark+1)
	}
	if err := resumed.Flush(); err != nil {
		t.Fatalf("flush resumed: %v", err)
	}
	acks := receiveN(t, cb.acks, 1, "OnAck calls")
	if err := resumed.Close(); err != nil {
		t.Fatalf("close resumed: %v", err)
	}
	acks = append(acks, drain(cb.acks)...)
	if len(acks) != 1 || acks[0] != offset {
		t.Fatalf("OnAck offsets = %v, want [%d]", acks, offset)
	}
}
