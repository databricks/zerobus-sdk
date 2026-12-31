//go:build zerobus_arrow

package arrowproto

import (
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
)

func BenchmarkFlightMaterializeAndSend(b *testing.B) {
	for _, tc := range []struct {
		name        string
		compression Compression
		batch       func() arrow.RecordBatch
	}{
		{name: "small", batch: benchmarkSmallBatch},
		{name: "large_zstd", compression: CompressionZstd, batch: benchmarkLargeZstdBatch},
		{name: "large_view", batch: benchmarkLargeViewBatch},
	} {
		b.Run(tc.name, func(b *testing.B) {
			batch := tc.batch()
			defer batch.Release()
			protocol, err := New(batch.Schema(), Options{Compression: tc.compression})
			if err != nil {
				b.Fatal(err)
			}
			payload, err := protocol.EncodeRecordBatch(batch)
			if err != nil {
				b.Fatal(err)
			}
			b.Logf("chunk rows: %v", payload.chunkRows)
			b.Run("materialize", func(b *testing.B) {
				b.ReportAllocs()
				for range b.N {
					if _, err := protocol.EncodeRecordBatch(batch); err != nil {
						b.Fatal(err)
					}
				}
			})
			b.Run("send", func(b *testing.B) {
				wire := &flightWire{rpc: &discardFlightRPC{}, protocol: protocol}
				b.ReportAllocs()
				for range b.N {
					if _, err := wire.SendWithReceipt(payload); err != nil {
						b.Fatal(err)
					}
				}
			})
		})
	}
}

func benchmarkSmallBatch() arrow.RecordBatch {
	schema := idSchema(nil)
	builder := array.NewInt32Builder(memory.DefaultAllocator)
	builder.AppendValues(make([]int32, 1024), nil)
	column := builder.NewArray()
	builder.Release()
	batch := array.NewRecordBatch(schema, []arrow.Array{column}, 1024)
	column.Release()
	return batch
}

func benchmarkLargeZstdBatch() arrow.RecordBatch {
	const rows = 600_000
	schema := arrow.NewSchema([]arrow.Field{{Name: "value", Type: arrow.PrimitiveTypes.Uint64}}, nil)
	builder := array.NewUint64Builder(memory.DefaultAllocator)
	builder.Reserve(rows)
	rng := rand.New(rand.NewPCG(42, 1))
	for range rows {
		builder.Append(rng.Uint64())
	}
	column := builder.NewArray()
	builder.Release()
	batch := array.NewRecordBatch(schema, []arrow.Array{column}, rows)
	column.Release()
	return batch
}

func benchmarkLargeViewBatch() arrow.RecordBatch {
	const rows = 12
	schema := arrow.NewSchema([]arrow.Field{{Name: "value", Type: arrow.BinaryTypes.StringView}}, nil)
	builder := array.NewStringViewBuilder(memory.DefaultAllocator)
	value := strings.Repeat("v", 512*1024)
	for range rows {
		builder.Append(value)
	}
	column := builder.NewArray()
	builder.Release()
	batch := array.NewRecordBatch(schema, []arrow.Array{column}, rows)
	column.Release()
	return batch
}
