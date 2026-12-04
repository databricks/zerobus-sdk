//go:build zerobus_pat

package transport_test

import (
	"context"
	"testing"

	"github.com/databricks/zerobus-sdk/purego/internal/auth"
	"github.com/databricks/zerobus-sdk/purego/internal/transport"
	"github.com/databricks/zerobus-sdk/purego/internal/zerobuspb"
)

func TestOpenSendsPersonalAccessTokenOnce(t *testing.T) {
	srv := &fakeServer{streamID: "s", seen: make(chan observed, 1)}
	conn := dialFake(t, srv)

	p, err := auth.NewPersonalAccessTokenHeadersProvider("dapi-test-token")
	if err != nil {
		t.Fatalf("NewPersonalAccessTokenHeadersProvider: %v", err)
	}
	stream, err := conn.Open(context.Background(), transport.StreamParams{
		TableName:       "c.s.t",
		RecordType:      zerobuspb.RecordType_JSON,
		HeadersProvider: p,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer stream.Close()

	got := <-srv.seen
	if got.auth != "Bearer dapi-test-token" || got.authCount != 1 {
		t.Fatalf("server saw authorization %q (count %d), want %q exactly once",
			got.auth, got.authCount, "Bearer dapi-test-token")
	}
	if got.tableName != "c.s.t" || got.tableNameCount != 1 {
		t.Fatalf("server saw table name %q (count %d), want %q exactly once",
			got.tableName, got.tableNameCount, "c.s.t")
	}
}

func TestCanRefreshCredentialsPersonalAccessToken(t *testing.T) {
	p, err := auth.NewPersonalAccessTokenHeadersProvider("dapi-test-token")
	if err != nil {
		t.Fatalf("NewPersonalAccessTokenHeadersProvider: %v", err)
	}
	if transport.CanRefreshCredentials(p) {
		t.Fatal("CanRefreshCredentials = true, want false for a personal access token")
	}
}
