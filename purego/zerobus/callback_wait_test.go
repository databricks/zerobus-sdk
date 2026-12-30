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
