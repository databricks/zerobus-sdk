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
	if c.validateNullCollections {
		t.Fatal("scalar descriptor unexpectedly requires collection validation")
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

func TestConverter_RejectsNullCollections(t *testing.T) {
	converter, err := NewFromDescriptorProtoBytes(collectionDescriptorBytes(t))
	if err != nil {
		t.Fatalf("NewFromDescriptorProtoBytes() error = %v", err)
	}
	if !converter.validateNullCollections {
		t.Fatal("collection descriptor does not require collection validation")
	}
	for _, record := range []string{
		`{}`,
		`{"items":[],"lookup":{}}`,
		`{"items":[],"lookup":{"null-key":1}}`,
	} {
		if _, err := converter.EncodeJSONBytes([]byte(record)); err != nil {
			t.Fatalf("valid record %s rejected: %v", record, err)
		}
	}
	tests := []struct {
		name   string
		record string
	}{
		{name: "array field", record: `{"items":null,"lookup":{}}`},
		{name: "map field", record: `{"items":[],"lookup":null}`},
		{name: "array element", record: `{"items":[null],"lookup":{}}`},
		{name: "map value", record: `{"items":[],"lookup":{"a":null}}`},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := converter.EncodeJSONBytes([]byte(tc.record)); err == nil {
				t.Fatalf("null collection value in %s was accepted", tc.record)
			}
		})
	}
}

func TestConverter_DetectsNestedCollections(t *testing.T) {
	desc, err := schema.DescriptorFromUCColumns([]schema.UcColumn{{
		Name:     "payload",
		TypeName: "STRUCT",
		TypeJSON: `{"type":"struct","fields":[{"name":"items","type":` +
			`{"type":"array","elementType":"long","containsNull":false},"nullable":false}]}`,
		Position: 0,
	}}, "NestedCollections")
	if err != nil {
		t.Fatalf("DescriptorFromUCColumns() error = %v", err)
	}
	encoded, err := proto.Marshal(desc)
	if err != nil {
		t.Fatalf("marshal descriptor: %v", err)
	}
	converter, err := NewFromDescriptorProtoBytes(encoded)
	if err != nil {
		t.Fatalf("NewFromDescriptorProtoBytes() error = %v", err)
	}
	if !converter.validateNullCollections {
		t.Fatal("nested collection descriptor does not require collection validation")
	}
	if _, err := converter.EncodeJSONBytes([]byte(`{"payload":{"items":[null]}}`)); err == nil {
		t.Fatal("null nested collection element was accepted")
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

func TestConverter_JSONNameTakesPrecedenceOverProtoName(t *testing.T) {
	desc := &descriptorpb.DescriptorProto{
		Name: proto.String("Names"),
		Field: []*descriptorpb.FieldDescriptorProto{
			{Name: proto.String("fooBar"), JsonName: proto.String("other"), Number: proto.Int32(1), Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(), Type: descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum()},
			{Name: proto.String("foo_bar"), JsonName: proto.String("fooBar"), Number: proto.Int32(2), Label: descriptorpb.FieldDescriptorProto_LABEL_REPEATED.Enum(), Type: descriptorpb.FieldDescriptorProto_TYPE_INT64.Enum()},
		},
	}
	data, err := proto.Marshal(desc)
	if err != nil {
		t.Fatal(err)
	}
	converter, err := NewFromDescriptorProtoBytes(data)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := converter.EncodeJSONBytes([]byte(`{"fooBar":null}`)); err == nil || !strings.Contains(err.Error(), "collection field") {
		t.Fatalf("error = %v, want null collection error for JSON name", err)
	}
	if _, err := converter.EncodeJSONBytes([]byte(`{"foo_bar":null}`)); err == nil || !strings.Contains(err.Error(), "collection field") {
		t.Fatalf("error = %v, want null collection error for proto name", err)
	}
	if _, err := converter.EncodeJSONBytes([]byte(`{"other":null}`)); err != nil {
		t.Fatalf("nullable scalar rejected: %v", err)
	}
}

func TestConverter_RejectsNestedNullCollections(t *testing.T) {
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
	for _, record := range []string{
		`{"payload":{"items":null}}`, `{"payload":{"lookup":null}}`,
		`{"payload":{"items":[null]}}`, `{"payload":{"lookup":{"a":null}}}`,
	} {
		if _, err := converter.EncodeJSONBytes([]byte(record)); err == nil {
			t.Errorf("accepted %s", record)
		}
	}
	if _, err := converter.EncodeJSONBytes([]byte(`{"payload":{"items":[],"lookup":{}}}`)); err != nil {
		t.Fatal(err)
	}
}

func TestConverter_RejectsNullCollectionsInArrayAndMapMessages(t *testing.T) {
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
	for _, record := range []string{
		`{"outer_list":[{"items":null}]}`, `{"outer_list":[{"lookup":null}]}`,
		`{"outer_map":{"a":{"items":null}}}`, `{"outer_map":{"a":{"lookup":null}}}`,
		`{"outer_list":[null]}`, `{"outer_map":{"a":null}}`,
	} {
		if _, err := converter.EncodeJSONBytes([]byte(record)); err == nil {
			t.Errorf("accepted %s", record)
		}
	}
	if _, err := converter.EncodeJSONBytes([]byte(`{"outer_list":[{"items":[],"lookup":{}}],"outer_map":{"a":{"items":[],"lookup":{}}}}`)); err != nil {
		t.Fatal(err)
	}
}
