//go:build zerobus_pat

package zerobus_test

import (
	"context"
	"log"

	"github.com/databricks/zerobus-sdk/purego/zerobus"
)

// Authenticate with a Databricks personal access token (Private Preview)
// instead of OAuth client credentials. The workspace URL is not used. Build
// with -tags zerobus_pat.
func ExampleSDK_CreateStreamWithPersonalAccessToken() {
	ctx := context.Background()
	sdk, err := zerobus.New(
		serverEndpoint(),
		workspaceURL(),
	)
	if err != nil {
		log.Fatal(err)
	}
	defer sdk.Close()

	stream, err := sdk.CreateStreamWithPersonalAccessToken(ctx,
		"catalog.schema.table", personalAccessToken(), zerobus.WithJSON())
	if err != nil {
		log.Fatal(err)
	}
	defer stream.Close()

	if _, err := stream.IngestRecordOffsetContext(ctx, zerobus.JSONRecord([]byte(`{"id":1}`))); err != nil {
		log.Fatal(err)
	}
	if err := stream.FlushContext(ctx); err != nil {
		log.Fatal(err)
	}
}

// Stand-in so the example compiles without external configuration.
func personalAccessToken() string { return "" }
