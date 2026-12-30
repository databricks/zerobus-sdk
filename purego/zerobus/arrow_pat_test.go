//go:build zerobus_arrow && zerobus_pat

package zerobus

import (
	"context"
	"testing"
	"time"
)

func TestArrowStreamPersonalAccessToken(t *testing.T) {
	sdk, fake, schema := publicArrowSetup(t, true)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	st, err := sdk.CreateArrowStreamWithPersonalAccessToken(ctx, "c.s.t", "test-token", schema, &ArrowStreamOptions{WaitForReady: true})
	if err != nil {
		t.Fatal(err)
	}
	batch := publicArrowBatch(t, schema)
	defer batch.Release()
	for i := 0; i < 2; i++ {
		if _, err := st.IngestBatchOffset(batch); err != nil {
			t.Fatal(err)
		}
	}
	if err := st.Flush(); err != nil {
		t.Fatal(err)
	}
	if got := <-fake.headers; got != "Bearer test-token" {
		t.Fatalf("authorization = %q", got)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := sdk.CreateArrowStreamWithPersonalAccessToken(ctx, "c.s.t", "", schema, nil); err == nil || Retryable(err) {
		t.Fatalf("empty PAT = %v", err)
	}
}
