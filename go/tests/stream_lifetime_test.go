package tests

import (
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	zerobus "github.com/databricks/zerobus-sdk/go"
)

// A blocking stream call that is the caller's last use of the stream keeps the
// stream alive until the native call returns. Without that, the stream's
// finalizer can close and free it while the FFI still uses it. Each test delays
// the server's ack, runs GCs while the call waits, and swaps in a finalizer that
// records that it ran. That finalizer defers the real Close until the call has
// returned, so a failing run reports the bug instead of using freed memory.
//
// The reading is taken while the call is still blocked. Once the call returns,
// the stream is unreachable and may be finalized correctly, so a later reading
// could fail a correct build.

// watchFinalizer replaces the finalizer of a stream (a *ZerobusStream or a
// *ZerobusArrowStream). Call the returned release once the call under test has
// returned: it lets the finalizer close the stream, then runs GCs until it has.
func watchFinalizer[S interface{ Close() error }](t *testing.T, stream S) (finalized *atomic.Bool, release func()) {
	finalized = new(atomic.Bool)
	returned := make(chan struct{})
	closed := make(chan struct{})
	runtime.SetFinalizer(stream, nil)
	runtime.SetFinalizer(stream, func(st S) {
		finalized.Store(true)
		go func() {
			<-returned
			st.Close()
			close(closed)
		}()
	})
	return finalized, func() {
		close(returned)
		for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); {
			runtime.GC()
			select {
			case <-closed:
				return
			case <-time.After(20 * time.Millisecond):
			}
		}
		t.Error("the stream was never finalized and closed")
	}
}

// gcWindow is how long gcDuringCall runs GCs. It must end well before the
// delayed ack, while the call under test is still blocked.
const gcWindow = 400 * time.Millisecond

// gcDuringCall runs GCs for gcWindow, then reads whether the stream has been
// finalized. Call the returned check right after the call under test returns.
// It fails the test if the stream was finalized during the window, or if the
// call returned before the window ended, which would leave nothing checked.
func gcDuringCall(finalized *atomic.Bool) (check func(t *testing.T, call string)) {
	var returned atomic.Bool
	type reading struct{ finalized, returned bool }
	seen := make(chan reading, 1)
	go func() {
		for end := time.Now().Add(gcWindow); time.Now().Before(end); {
			runtime.GC()
			time.Sleep(20 * time.Millisecond)
		}
		seen <- reading{finalized: finalized.Load(), returned: returned.Load()}
	}()
	return func(t *testing.T, call string) {
		t.Helper()
		returned.Store(true)
		r := <-seen
		switch {
		case r.returned:
			t.Fatalf("%s returned within %v, before the GC window ended; raise lifetimeAckDelayMs", call, gcWindow)
		case r.finalized:
			t.Fatalf("the stream was finalized while %s was running", call)
		}
	}
}

// lifetimeAckDelayMs delays the ack well past gcWindow.
const lifetimeAckDelayMs = 1000

// openDelayedAckStream opens a proto stream whose first record is acked after
// lifetimeAckDelayMs.
func openDelayedAckStream(t *testing.T) *zerobus.ZerobusStream {
	t.Helper()
	mockServer, serverURL, grpcServer, err := StartMockServer()
	if err != nil {
		t.Fatalf("start mock server: %v", err)
	}
	t.Cleanup(grpcServer.Stop)
	mockServer.InjectResponses(testTableName, []MockResponse{
		CreateStreamResponse("lifetime_stream", 0),
		RecordAckResponse(0, lifetimeAckDelayMs),
	})
	sdk, err := zerobus.NewZerobusSdk(serverURL, "https://mock-uc.com")
	if err != nil {
		t.Fatalf("create SDK: %v", err)
	}
	t.Cleanup(sdk.Free)
	stream, err := sdk.CreateStreamWithHeadersProvider(
		zerobus.TableProperties{TableName: testTableName, DescriptorProto: CreateTestDescriptorProto()},
		&TestHeadersProvider{},
		&zerobus.StreamConfigurationOptions{MaxInflightRequests: 100, Recovery: false},
	)
	if err != nil {
		t.Fatalf("create stream: %v", err)
	}
	return stream
}

func ingestOne(t *testing.T, stream *zerobus.ZerobusStream) int64 {
	t.Helper()
	offset, err := stream.IngestRecordOffset([]byte("record"))
	if err != nil {
		t.Fatalf("ingest: %v", err)
	}
	return offset
}

func TestStreamCallsKeepStreamAlive(t *testing.T) {
	t.Run("flush", func(t *testing.T) {
		stream := openDelayedAckStream(t)
		ingestOne(t, stream)
		finalized, release := watchFinalizer(t, stream)
		defer release()
		check := gcDuringCall(finalized)
		err := stream.Flush() // the stream's last use
		check(t, "Flush")
		if err != nil {
			t.Fatalf("flush: %v", err)
		}
	})

	t.Run("wait_for_offset", func(t *testing.T) {
		stream := openDelayedAckStream(t)
		offset := ingestOne(t, stream)
		finalized, release := watchFinalizer(t, stream)
		defer release()
		check := gcDuringCall(finalized)
		err := stream.WaitForOffset(offset) // the stream's last use
		check(t, "WaitForOffset")
		if err != nil {
			t.Fatalf("wait: %v", err)
		}
	})

	// The deprecated RecordAck must keep its stream alive too: Await is often
	// the last use of the stream.
	t.Run("record_ack_await", func(t *testing.T) {
		stream := openDelayedAckStream(t)
		ack, err := stream.IngestRecord([]byte("record"))
		if err != nil {
			t.Fatalf("ingest: %v", err)
		}
		finalized, release := watchFinalizer(t, stream)
		defer release()
		check := gcDuringCall(finalized)
		_, err = ack.Await() // the stream is only reachable through ack
		check(t, "RecordAck.Await")
		if err != nil {
			t.Fatalf("await: %v", err)
		}
	})

	arrowStream := func(t *testing.T) (*zerobus.ZerobusArrowStream, int64) {
		t.Helper()
		mockServer, serverURL, stopServer, err := StartMockArrowServer()
		if err != nil {
			t.Fatalf("start Arrow mock server: %v", err)
		}
		t.Cleanup(stopServer)
		mockServer.SetAckDelay(lifetimeAckDelayMs * time.Millisecond)
		sdk, err := zerobus.NewZerobusSdk(serverURL, "https://mock-uc.com")
		if err != nil {
			t.Fatalf("create SDK: %v", err)
		}
		t.Cleanup(sdk.Free)
		schema := testArrowSchema()
		stream, err := sdk.CreateArrowStreamWithHeadersProvider(
			arrowTestTable, makeSchemaIPC(schema), &TestHeadersProvider{}, arrowOpts())
		if err != nil {
			t.Fatalf("create Arrow stream: %v", err)
		}
		// One row: the mock acks one row per batch by default.
		offset, err := stream.IngestBatch(makeBatchIPC(schema, []int32{1}))
		if err != nil {
			t.Fatalf("ingest batch: %v", err)
		}
		return stream, offset
	}

	t.Run("arrow_flush", func(t *testing.T) {
		stream, _ := arrowStream(t)
		finalized, release := watchFinalizer(t, stream)
		defer release()
		check := gcDuringCall(finalized)
		err := stream.Flush() // the stream's last use
		check(t, "Flush")
		if err != nil {
			t.Fatalf("flush: %v", err)
		}
	})

	t.Run("arrow_wait_for_offset", func(t *testing.T) {
		stream, offset := arrowStream(t)
		finalized, release := watchFinalizer(t, stream)
		defer release()
		check := gcDuringCall(finalized)
		err := stream.WaitForOffset(offset) // the stream's last use
		check(t, "WaitForOffset")
		if err != nil {
			t.Fatalf("wait: %v", err)
		}
	})
}

// A RecordAck awaited after its stream was closed reports the closed stream; it
// must not use the freed native stream.
func TestRecordAckAwaitAfterClose(t *testing.T) {
	stream := openDelayedAckStream(t)
	ack, err := stream.IngestRecord([]byte("record"))
	if err != nil {
		t.Fatalf("ingest: %v", err)
	}
	stream.Close()
	if _, err := ack.Await(); err == nil {
		t.Fatal("Await after Close succeeded, want a closed-stream error")
	}
}
