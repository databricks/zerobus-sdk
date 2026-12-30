package zerobus_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/databricks/zerobus-sdk/purego/zerobus"
)

func TestCreateStreamRejectsNegativeCallbackMaxWait(t *testing.T) {
	conn := dialEcho(t, &echoServer{streamID: "callback-wait"})
	sdk := zerobus.NewWithConn(conn, "https://ws.zerobus.databricks.com", "https://ws.databricks.com")
	provider := zerobus.NewStaticHeadersProvider(map[string]string{"authorization": "Bearer test-token"})
	_, err := sdk.CreateStreamWithProvider(context.Background(), "main.sales.orders", provider,
		zerobus.WithJSON(), zerobus.WithCallbackMaxWait(-time.Second))
	const want = "zerobus: CreateStreamWithProvider: WithCallbackMaxWait must be at least 0, got -1s"
	if err == nil || err.Error() != want {
		t.Fatalf("CreateStreamWithProvider error = %v, want %q", err, want)
	}
}

// blockingCallback blocks in OnAck until release is closed.
type blockingCallback struct {
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (c *blockingCallback) OnAck(int64) {
	c.once.Do(func() { close(c.entered) })
	<-c.release
}

func (c *blockingCallback) OnError(int64, error) {}

// sdkClosingCallback calls SDK.Close from OnAck and records how long the call
// took, then blocks until released.
type sdkClosingCallback struct {
	entered chan struct{}
	closed  chan struct{}
	release chan struct{}
	sdk     *zerobus.SDK
	once    sync.Once
	mu      sync.Mutex
	elapsed time.Duration
	err     error
}

func (c *sdkClosingCallback) OnAck(int64) {
	c.once.Do(func() {
		close(c.entered)
		start := time.Now()
		err := c.sdk.Close()
		c.mu.Lock()
		c.err = err
		c.elapsed = time.Since(start)
		c.mu.Unlock()
		c.closed <- struct{}{}
	})
	<-c.release
}

func (c *sdkClosingCallback) OnError(int64, error) {}

// A callback that calls SDK.Close must not wait on itself: Close waits for
// pending callbacks on the calling goroutine, where the self-call skip
// applies. With CallbackWaitUnbounded that skip is the only thing that lets
// Close return, so it must do so well below a 5 s guard.
func TestSDKCloseFromCallbackDoesNotWaitForItself(t *testing.T) {
	conn := dialEcho(t, &echoServer{streamID: "callback-sdkclose-self"})
	sdk := zerobus.NewWithConn(conn, "https://ws.zerobus.databricks.com", "https://ws.databricks.com")
	provider := zerobus.NewStaticHeadersProvider(map[string]string{"authorization": "Bearer test-token"})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cb := &sdkClosingCallback{
		entered: make(chan struct{}),
		closed:  make(chan struct{}, 1),
		release: make(chan struct{}),
		sdk:     sdk,
	}
	defer close(cb.release)
	stream, err := sdk.CreateStreamWithProvider(ctx, "main.sales.orders", provider,
		zerobus.WithJSON(), zerobus.WithAckCallback(cb), zerobus.WithCallbackMaxWait(zerobus.CallbackWaitUnbounded))
	if err != nil {
		t.Fatalf("CreateStreamWithProvider: %v", err)
	}
	if _, err := stream.IngestRecordOffsetContext(ctx, []byte(`{"id":1}`)); err != nil {
		t.Fatal(err)
	}
	if err := stream.FlushContext(ctx); err != nil {
		t.Fatal(err)
	}
	<-cb.entered
	select {
	case <-cb.closed:
		cb.mu.Lock()
		defer cb.mu.Unlock()
		if cb.err != nil {
			t.Fatalf("SDK.Close from a callback: %v", cb.err)
		}
		if cb.elapsed >= time.Second {
			t.Fatalf("SDK.Close from a callback took %v, so it waited on itself", cb.elapsed)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("SDK.Close called from a callback deadlocked on the callback")
	}
}

// SDK.Close still waits, up to the configured bound, for a blocked callback on
// another stream: it stays pending while the callback blocks and returns once
// the callback is released, well below the 5 s default.
func TestSDKCloseWaitsForBlockedCallbackUpToBound(t *testing.T) {
	conn := dialEcho(t, &echoServer{streamID: "callback-sdkclose-blocked"})
	sdk := zerobus.NewWithConn(conn, "https://ws.zerobus.databricks.com", "https://ws.databricks.com")
	provider := zerobus.NewStaticHeadersProvider(map[string]string{"authorization": "Bearer test-token"})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	blocked := &blockingCallback{entered: make(chan struct{}), release: make(chan struct{})}
	stream, err := sdk.CreateStreamWithProvider(ctx, "main.sales.orders", provider,
		zerobus.WithJSON(), zerobus.WithAckCallback(blocked), zerobus.WithCallbackMaxWait(2*time.Second))
	if err != nil {
		t.Fatalf("CreateStreamWithProvider: %v", err)
	}
	if _, err := stream.IngestRecordOffsetContext(ctx, []byte(`{"id":1}`)); err != nil {
		t.Fatal(err)
	}
	if err := stream.FlushContext(ctx); err != nil {
		t.Fatal(err)
	}
	<-blocked.entered
	closed := make(chan error, 1)
	go func() { closed <- sdk.Close() }()
	select {
	case err := <-closed:
		t.Fatalf("SDK.Close returned while the callback was blocked: %v", err)
	case <-time.After(1200 * time.Millisecond):
	}
	close(blocked.release)
	select {
	case err := <-closed:
		if err != nil {
			t.Fatalf("SDK.Close: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("SDK.Close did not return after the callback was released")
	}
}

// Stream.Close with a positive callback wait stays pending while a callback
// blocks, and returns once the callback is released, before the wait bound.
func TestStreamCloseWaitsForBlockedCallbackUntilReleased(t *testing.T) {
	conn := dialEcho(t, &echoServer{streamID: "callback-close-blocked"})
	sdk := zerobus.NewWithConn(conn, "https://ws.zerobus.databricks.com", "https://ws.databricks.com")
	provider := zerobus.NewStaticHeadersProvider(map[string]string{"authorization": "Bearer test-token"})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	blocked := &blockingCallback{entered: make(chan struct{}), release: make(chan struct{})}
	stream, err := sdk.CreateStreamWithProvider(ctx, "main.sales.orders", provider,
		zerobus.WithJSON(), zerobus.WithAckCallback(blocked), zerobus.WithCallbackMaxWait(2*time.Second))
	if err != nil {
		t.Fatalf("CreateStreamWithProvider: %v", err)
	}
	if _, err := stream.IngestRecordOffsetContext(ctx, []byte(`{"id":1}`)); err != nil {
		t.Fatal(err)
	}
	if err := stream.FlushContext(ctx); err != nil {
		t.Fatal(err)
	}
	<-blocked.entered
	closed := make(chan error, 1)
	go func() { closed <- stream.Close() }()
	select {
	case err := <-closed:
		t.Fatalf("Close returned while the callback was blocked: %v", err)
	case <-time.After(1200 * time.Millisecond):
	}
	close(blocked.release)
	select {
	case err := <-closed:
		if err != nil {
			t.Fatalf("Close: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Close did not return after the callback was released")
	}
}

func TestStreamCloseWithZeroCallbackMaxWaitDoesNotWaitForCallback(t *testing.T) {
	conn := dialEcho(t, &echoServer{streamID: "callback-zero"})
	sdk := zerobus.NewWithConn(conn, "https://ws.zerobus.databricks.com", "https://ws.databricks.com")
	provider := zerobus.NewStaticHeadersProvider(map[string]string{"authorization": "Bearer test-token"})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cb := &blockingCallback{entered: make(chan struct{}), release: make(chan struct{})}
	defer close(cb.release)
	stream, err := sdk.CreateStreamWithProvider(ctx, "main.sales.orders", provider,
		zerobus.WithJSON(), zerobus.WithAckCallback(cb), zerobus.WithCallbackMaxWait(0))
	if err != nil {
		t.Fatalf("CreateStreamWithProvider: %v", err)
	}
	if _, err := stream.IngestRecordOffsetContext(ctx, []byte(`{"id":1}`)); err != nil {
		t.Fatal(err)
	}
	if err := stream.FlushContext(ctx); err != nil {
		t.Fatal(err)
	}
	<-cb.entered
	closed := make(chan error, 1)
	go func() { closed <- stream.Close() }()
	select {
	case err := <-closed:
		if err != nil {
			t.Fatalf("Close: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Close waited for a blocked callback with a zero callback wait")
	}
}
