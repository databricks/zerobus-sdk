package dynamicproto

import (
	"strconv"
	"strings"
	"testing"

	"github.com/databricks/zerobus-sdk/purego/internal/schema"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"
)

func testDescriptorBytes(t *testing.T) []byte {
	t.Helper()
	desc := &descriptorpb.DescriptorProto{
		Name: proto.String("Order"),
		Field: []*descriptorpb.FieldDescriptorProto{
			{
				Name:     proto.String("id"),
				Number:   proto.Int32(1),
				Label:    descriptorpb.FieldDescriptorProto_LABEL_REQUIRED.Enum(),
				Type:     descriptorpb.FieldDescriptorProto_TYPE_INT64.Enum(),
				JsonName: proto.String("id"),
			},
			{
				Name:     proto.String("customer"),
				Number:   proto.Int32(2),
				Label:    descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(),
				Type:     descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum(),
				JsonName: proto.String("customer"),
			},
		},
	}
	b, err := proto.Marshal(desc)
	if err != nil {
		t.Fatalf("marshal descriptor: %v", err)
	}
	return b
}

func collectionDescriptorBytes(t testing.TB) []byte {
	t.Helper()
	desc, err := schema.DescriptorFromUCColumns([]schema.UcColumn{
		{
			Name:     "items",
			TypeName: "ARRAY",
			TypeJSON: `{"type":"array","elementType":"long","containsNull":true}`,
			Nullable: true,
			Position: 0,
		},
		{
			Name:     "lookup",
			TypeName: "MAP",
			TypeJSON: `{"type":"map","keyType":"string","valueType":"long","valueContainsNull":true}`,
			Nullable: true,
			Position: 1,
		},
	}, "Collections")
	if err != nil {
		t.Fatalf("DescriptorFromUCColumns() error = %v", err)
	}
	encoded, err := proto.Marshal(desc)
	if err != nil {
		t.Fatalf("marshal descriptor: %v", err)
	}
	return encoded
}

func TestConverter_EncodeJSONBytes(t *testing.T) {
	c, err := NewFromDescriptorProtoBytes(testDescriptorBytes(t))
	if err != nil {
		t.Fatalf("NewFromDescriptorProtoBytes() error = %v", err)
	}
	out, err := c.EncodeJSONBytes([]byte(`{"id": 123, "customer":"alice"}`))
	if err != nil {
		t.Fatalf("EncodeJSONBytes() error = %v", err)
	}
	if len(out) == 0 {
		t.Fatalf("expected encoded bytes")
	}
	msg := dynamicpb.NewMessage(c.message)
	if err := proto.Unmarshal(out, msg); err != nil {
		t.Fatalf("decode encoded bytes: %v", err)
	}
	id := c.message.Fields().ByName("id")
	if got := msg.Get(id).Int(); got != 123 {
		t.Fatalf("id = %d, want 123", got)
	}
}

func TestConverter_MissingRequiredField(t *testing.T) {
	c, err := NewFromDescriptorProtoBytes(testDescriptorBytes(t))
	if err != nil {
		t.Fatalf("NewFromDescriptorProtoBytes() error = %v", err)
	}
	_, err = c.EncodeJSONBytes([]byte(`{"customer":"alice"}`))
	if err == nil {
		t.Fatalf("expected required-field error")
	}
	if !strings.Contains(err.Error(), "required") {
		t.Fatalf("error = %v, want missing required field", err)
	}
}

func TestConverter_MissingNestedRequiredFields(t *testing.T) {
	desc, err := schema.DescriptorFromUCColumns([]schema.UcColumn{
		{
			Name:     "addr",
			TypeName: "STRUCT",
			TypeJSON: `{"type":"struct","fields":[` +
				`{"name":"zip","type":"string","nullable":false},` +
				`{"name":"geo","type":{"type":"struct","fields":[` +
				`{"name":"lat","type":"double","nullable":false}` +
				`]},"nullable":true}` +
				`]}`,
			Nullable: true,
			Position: 0,
		},
		{
			Name:     "items",
			TypeName: "ARRAY",
			TypeJSON: `{"type":"array","elementType":{"type":"struct","fields":[` +
				`{"name":"id","type":"long","nullable":false},` +
				`{"name":"inner","type":{"type":"struct","fields":[` +
				`{"name":"id","type":"long","nullable":false}` +
				`]},"nullable":true}` +
				`]},"containsNull":false}`,
			Nullable: false,
			Position: 1,
		},
		{
			Name:     "lookup",
			TypeName: "MAP",
			TypeJSON: `{"type":"map","keyType":"string","valueType":{"type":"struct","fields":[` +
				`{"name":"v","type":"string","nullable":false}` +
				`]},"valueContainsNull":false}`,
			Nullable: false,
			Position: 2,
		},
	}, "RequiredFields")
	if err != nil {
		t.Fatalf("DescriptorFromUCColumns() error = %v", err)
	}
	descriptorBytes, err := proto.Marshal(desc)
	if err != nil {
		t.Fatalf("marshal descriptor: %v", err)
	}
	converter, err := NewFromDescriptorProtoBytes(descriptorBytes)
	if err != nil {
		t.Fatalf("NewFromDescriptorProtoBytes() error = %v", err)
	}

	tests := []struct {
		name    string
		record  string
		missing string
	}{
		{name: "struct", record: `{"addr":{}}`, missing: "zip"},
		{name: "array element", record: `{"items":[{"id":"1"},{}]}`, missing: "id"},
		{name: "map value", record: `{"lookup":{"work":{}}}`, missing: "v"},
		{
			name:    "deep struct",
			record:  `{"addr":{"zip":"12345","geo":{}}}`,
			missing: "lat",
		},
		{
			name:    "deep array element",
			record:  `{"items":[{"id":"1","inner":{}}]}`,
			missing: "id",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := converter.EncodeJSONBytes([]byte(tc.record))
			if err == nil {
				t.Fatalf("missing nested required field %q was accepted", tc.missing)
			}
			if !strings.Contains(err.Error(), "required") ||
				!strings.Contains(err.Error(), tc.missing) {
				t.Fatalf("error = %v, want required field %q", err, tc.missing)
			}
		})
	}

	if _, err := converter.EncodeJSONBytes([]byte(
		`{"addr":{"zip":"12345","geo":{"lat":1.5}},` +
			`"items":[{"id":"1","inner":{"id":"2"}}],` +
			`"lookup":{"work":{"v":"ok"}}}`,
	)); err != nil {
		t.Fatalf("complete nested record rejected: %v", err)
	}
}

func TestConverter_UnknownFieldRejected(t *testing.T) {
	c, err := NewFromDescriptorProtoBytes(testDescriptorBytes(t))
	if err != nil {
		t.Fatalf("NewFromDescriptorProtoBytes() error = %v", err)
	}
	if _, err := c.EncodeJSONBytes([]byte(`{"id":1, "unknown": true}`)); err == nil {
		t.Fatal("unknown field was accepted")
	} else if !strings.Contains(err.Error(), "unknown") {
		t.Fatalf("EncodeJSONBytes() error = %v, want unknown-field error", err)
	}
}

// assertNullCollections checks that each null record decodes like empty, and
// that each bad record fails with a null error from the JSON parser.
func assertNullCollections(t *testing.T, converter *Converter, empty string, nulls, bad []string) {
	t.Helper()
	want, err := converter.EncodeJSONBytes([]byte(empty))
	if err != nil {
		t.Fatalf("EncodeJSONBytes(%s) error = %v", empty, err)
	}
	for _, record := range nulls {
		got, err := converter.EncodeJSONBytes([]byte(record))
		if err != nil {
			t.Errorf("EncodeJSONBytes(%s) error = %v, want the bytes of %s", record, err, empty)
			continue
		}
		gotMsg, wantMsg := dynamicpb.NewMessage(converter.message), dynamicpb.NewMessage(converter.message)
		if err := proto.Unmarshal(got, gotMsg); err != nil {
			t.Fatalf("decode %x: %v", got, err)
		}
		if err := proto.Unmarshal(want, wantMsg); err != nil {
			t.Fatalf("decode %x: %v", want, err)
		}
		if !proto.Equal(gotMsg, wantMsg) {
			t.Errorf("EncodeJSONBytes(%s) = %x, want the message of %s (%x)", record, got, empty, want)
		}
	}
	for _, record := range bad {
		_, err := converter.EncodeJSONBytes([]byte(record))
		if err == nil || !strings.HasPrefix(err.Error(), "dynamicproto: parse JSON payload: ") ||
			!strings.Contains(err.Error(), "null") {
			t.Errorf("EncodeJSONBytes(%s) error = %v, want a JSON parse error about null", record, err)
		}
	}
}

func TestConverter_NullCollections(t *testing.T) {
	converter, err := NewFromDescriptorProtoBytes(collectionDescriptorBytes(t))
	if err != nil {
		t.Fatalf("NewFromDescriptorProtoBytes() error = %v", err)
	}
	assertNullCollections(t, converter, `{}`,
		[]string{`{"items":null}`, `{"lookup":null}`, `{"items":null,"lookup":null}`, `{"items":[],"lookup":{}}`},
		[]string{`{"items":[null]}`, `{"items":[1,null]}`, `{"lookup":{"a":null}}`},
	)
	if _, err := converter.EncodeJSONBytes([]byte(`{"items":[],"lookup":{"null-key":1}}`)); err != nil {
		t.Fatalf("map key named null rejected: %v", err)
	}
}

func TestConverter_RejectsMalformedDescriptor(t *testing.T) {
	_, err := NewFromDescriptorProtoBytes([]byte{0x0a, 0x01})
	if err == nil {
		t.Fatal("expected malformed descriptor error")
	}
	if !strings.Contains(err.Error(), "parse descriptor bytes") {
		t.Fatalf("error = %v, want descriptor parse error", err)
	}
}

func BenchmarkConverter_EncodeJSONBytes_WideScalarRecord(b *testing.B) {
	const columns = 105
	desc := &descriptorpb.DescriptorProto{Name: proto.String("WideRecord")}
	var record strings.Builder
	record.WriteByte('{')
	for i := 0; i < columns; i++ {
		name := "field_" + strconv.Itoa(i)
		desc.Field = append(desc.Field, &descriptorpb.FieldDescriptorProto{
			Name:     proto.String(name),
			Number:   proto.Int32(int32(i + 1)),
			Label:    descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(),
			Type:     descriptorpb.FieldDescriptorProto_TYPE_INT64.Enum(),
			JsonName: proto.String(name),
		})
		if i > 0 {
			record.WriteByte(',')
		}
		record.WriteByte('"')
		record.WriteString(name)
		record.WriteString(`":`)
		record.WriteString(strconv.Itoa(i))
	}
	record.WriteByte('}')

	encoded, err := proto.Marshal(desc)
	if err != nil {
		b.Fatalf("marshal descriptor: %v", err)
	}
	converter, err := NewFromDescriptorProtoBytes(encoded)
	if err != nil {
		b.Fatalf("NewFromDescriptorProtoBytes() error = %v", err)
	}
	payload := []byte(record.String())

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if _, err := converter.EncodeJSONBytes(payload); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkConverter_EncodeJSONBytes_CollectionsWithoutNull(b *testing.B) {
	converter, err := NewFromDescriptorProtoBytes(collectionDescriptorBytes(b))
	if err != nil {
		b.Fatalf("NewFromDescriptorProtoBytes() error = %v", err)
	}
	payload := []byte(`{"items":[1,2,3],"lookup":{"a":1,"b":2}}`)

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if _, err := converter.EncodeJSONBytes(payload); err != nil {
			b.Fatal(err)
		}
	}
}

func TestConverter_NestedNullCollections(t *testing.T) {
	desc, err := schema.DescriptorFromUCColumns([]schema.UcColumn{{
		Name: "payload", TypeName: "STRUCT", Nullable: true,
		TypeJSON: `{"type":"struct","fields":[` +
			`{"name":"items","type":{"type":"array","elementType":"long","containsNull":true},"nullable":true},` +
			`{"name":"lookup","type":{"type":"map","keyType":"string","valueType":"long","valueContainsNull":true},"nullable":true}]}`,
	}}, "Nested")
	if err != nil {
		t.Fatal(err)
	}
	data, err := proto.Marshal(desc)
	if err != nil {
		t.Fatal(err)
	}
	converter, err := NewFromDescriptorProtoBytes(data)
	if err != nil {
		t.Fatal(err)
	}
	assertNullCollections(t, converter, `{"payload":{}}`,
		[]string{`{"payload":{"items":null}}`, `{"payload":{"lookup":null}}`, `{"payload":{"items":[],"lookup":{}}}`},
		[]string{`{"payload":{"items":[null]}}`, `{"payload":{"lookup":{"a":null}}}`},
	)
}

func TestConverter_NullCollectionsInArrayAndMapMessages(t *testing.T) {
	inner := `{"type":"struct","fields":[{"name":"items","type":{"type":"array","elementType":"long","containsNull":true},"nullable":true},{"name":"lookup","type":{"type":"map","keyType":"string","valueType":"long","valueContainsNull":true},"nullable":true}]}`
	desc, err := schema.DescriptorFromUCColumns([]schema.UcColumn{
		{Name: "outer_list", TypeName: "ARRAY", Nullable: true, TypeJSON: `{"type":"array","elementType":` + inner + `,"containsNull":true}`},
		{Name: "outer_map", TypeName: "MAP", Position: 1, Nullable: true, TypeJSON: `{"type":"map","keyType":"string","valueType":` + inner + `,"valueContainsNull":true}`},
	}, "NestedCollectionMessages")
	if err != nil {
		t.Fatal(err)
	}
	data, err := proto.Marshal(desc)
	if err != nil {
		t.Fatal(err)
	}
	converter, err := NewFromDescriptorProtoBytes(data)
	if err != nil {
		t.Fatal(err)
	}
	assertNullCollections(t, converter, `{"outer_list":[{}],"outer_map":{"a":{}}}`,
		[]string{
			`{"outer_list":[{"items":null,"lookup":null}],"outer_map":{"a":{"items":null,"lookup":null}}}`,
			`{"outer_list":[{"items":[],"lookup":{}}],"outer_map":{"a":{"items":[],"lookup":{}}}}`,
		},
		[]string{
			`{"outer_list":[null]}`, `{"outer_map":{"a":null}}`,
			`{"outer_list":[{"items":[null]}]}`, `{"outer_map":{"a":{"lookup":{"k":null}}}}`,
		},
	)
}
