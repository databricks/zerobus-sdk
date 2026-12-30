package schema

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/types/descriptorpb"
)

func fieldByName(t *testing.T, desc *descriptorpb.DescriptorProto, name string) *descriptorpb.FieldDescriptorProto {
	t.Helper()
	for _, field := range desc.GetField() {
		if field.GetName() == name {
			return field
		}
	}
	t.Fatalf("field %q not found", name)
	return nil
}

func TestDescriptorFromUCColumns_PrimitivesAndOrder(t *testing.T) {
	cols := []UcColumn{
		{Name: "b", TypeName: "INT", Position: 1},
		{Name: "a", TypeName: "STRING", Position: 0},
	}
	desc, err := DescriptorFromUCColumns(cols, "OrderMessage")
	if err != nil {
		t.Fatalf("DescriptorFromUCColumns() error = %v", err)
	}
	if got := desc.GetField()[0].GetName(); got != "a" {
		t.Fatalf("field[0].name = %q, want %q", got, "a")
	}
	if got := desc.GetField()[0].GetType(); got != descriptorpb.FieldDescriptorProto_TYPE_STRING {
		t.Fatalf("field[0].type = %v, want TYPE_STRING", got)
	}
	if got := desc.GetField()[1].GetNumber(); got != 2 {
		t.Fatalf("field[1].number = %d, want 2", got)
	}
}

func TestDescriptorFromUCColumns_ComplexTypes(t *testing.T) {
	cols := []UcColumn{
		{
			Name:     "attrs",
			TypeName: "MAP",
			TypeJSON: `{"name":"attrs","type":{"type":"map","keyType":"string","valueType":"integer","valueContainsNull":false}}`,
			Position: 0,
		},
		{
			Name:     "items",
			TypeName: "ARRAY",
			TypeJSON: `{"name":"items","type":{"type":"array","elementType":{"type":"struct","fields":[{"name":"id","type":"long","nullable":false}]},"containsNull":false}}`,
			Position: 1,
		},
	}
	desc, err := DescriptorFromUCColumns(cols, "Complex")
	if err != nil {
		t.Fatalf("DescriptorFromUCColumns() error = %v", err)
	}
	if len(desc.GetNestedType()) == 0 {
		t.Fatalf("expected nested messages for complex fields")
	}
	if got := desc.GetField()[0].GetLabel(); got != descriptorpb.FieldDescriptorProto_LABEL_REPEATED {
		t.Fatalf("map field label = %v, want REPEATED", got)
	}
	if got := desc.GetField()[1].GetLabel(); got != descriptorpb.FieldDescriptorProto_LABEL_REPEATED {
		t.Fatalf("array field label = %v, want REPEATED", got)
	}
}

func TestDescriptorFromUCColumns_CollectionNullability(t *testing.T) {
	tests := []struct {
		name   string
		column UcColumn
	}{
		{"nullable array", UcColumn{Name: "items", TypeName: "ARRAY", Nullable: true, TypeJSON: `{"type":"array","elementType":"long","containsNull":false}`}},
		{"nullable map", UcColumn{Name: "items", TypeName: "MAP", Nullable: true, TypeJSON: `{"type":"map","keyType":"string","valueType":"long","valueContainsNull":false}`}},
		{"nullable array elements", UcColumn{Name: "items", TypeName: "ARRAY", TypeJSON: `{"type":"array","elementType":"long","containsNull":true}`}},
		{"nullable struct elements", UcColumn{Name: "items", TypeName: "ARRAY", TypeJSON: `{"type":"array","elementType":{"type":"struct","fields":[{"name":"k","type":"string","nullable":true}]},"containsNull":true}`}},
		{"nullable map values", UcColumn{Name: "items", TypeName: "MAP", TypeJSON: `{"type":"map","keyType":"string","valueType":"integer","valueContainsNull":true}`}},
		{"nested collections", UcColumn{Name: "payload", TypeName: "STRUCT", TypeJSON: `{"type":"struct","fields":[{"name":"items","type":{"type":"array","elementType":"long","containsNull":true},"nullable":true},{"name":"props","type":{"type":"map","keyType":"string","valueType":"integer","valueContainsNull":true},"nullable":true}]}`}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			desc, err := DescriptorFromUCColumns([]UcColumn{tc.column}, "Message")
			if err != nil {
				t.Fatal(err)
			}
			if _, err := protodesc.NewFile(&descriptorpb.FileDescriptorProto{Name: proto.String("test.proto"), Syntax: proto.String("proto2"), MessageType: []*descriptorpb.DescriptorProto{desc}}, nil); err != nil {
				t.Fatal(err)
			}
			fields := desc.GetField()
			if tc.column.TypeName == "STRUCT" {
				fields = desc.GetNestedType()[0].GetField()
			}
			for _, field := range fields {
				if field.GetLabel() != descriptorpb.FieldDescriptorProto_LABEL_REPEATED {
					t.Fatalf("field %s is not repeated", field.GetName())
				}
			}
			if tc.column.TypeName == "MAP" {
				entry := desc.GetNestedType()[0]
				wantValue := descriptorpb.FieldDescriptorProto_TYPE_INT64
				if tc.name == "nullable map values" {
					wantValue = descriptorpb.FieldDescriptorProto_TYPE_INT32
				}
				if !entry.GetOptions().GetMapEntry() || fieldByName(t, entry, "key").GetType() != descriptorpb.FieldDescriptorProto_TYPE_STRING || fieldByName(t, entry, "value").GetType() != wantValue {
					t.Fatalf("bad map entry: %v", entry)
				}
			}
		})
	}
}

func TestDescriptorFromUCColumns_RejectsMissingCollectionNullability(t *testing.T) {
	for _, tc := range []struct {
		column UcColumn
		want   string
	}{
		{UcColumn{Name: "items", TypeName: "ARRAY", TypeJSON: `{"type":"array","elementType":"long"}`}, "missing containsNull"},
		{UcColumn{Name: "items", TypeName: "MAP", TypeJSON: `{"type":"map","keyType":"string","valueType":"long"}`}, "missing valueContainsNull"},
		{UcColumn{Name: "payload", TypeName: "STRUCT", TypeJSON: `{"type":"struct","fields":[` +
			`{"name":"items","type":{"type":"array","elementType":"long"},"nullable":true}]}`}, "missing containsNull"},
		{UcColumn{Name: "payload", TypeName: "STRUCT", TypeJSON: `{"type":"struct","fields":[` +
			`{"name":"props","type":{"type":"map","keyType":"string","valueType":"long"},"nullable":true}]}`}, "missing valueContainsNull"},
	} {
		_, err := DescriptorFromUCColumns([]UcColumn{tc.column}, "Message")
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("error = %v, want %q", err, tc.want)
		}
	}
}

func TestDescriptorFromUCColumns_ReservesMapEntryNamesBeforeStructNames(t *testing.T) {
	mapColumn := UcColumn{
		Name:     "tags",
		TypeName: "MAP",
		TypeJSON: `{"type":"map","keyType":"string","valueType":"integer","valueContainsNull":false}`,
	}
	structColumn := UcColumn{
		Name:     "tags_entry",
		TypeName: "STRUCT",
		TypeJSON: `{"type":"struct","fields":[{"name":"value","type":"string","nullable":true}]}`,
	}
	tests := []struct {
		name      string
		mapPos    int32
		structPos int32
	}{
		{name: "map first", mapPos: 0, structPos: 1},
		{name: "struct first", mapPos: 1, structPos: 0},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			mapCol := mapColumn
			mapCol.Position = tc.mapPos
			structCol := structColumn
			structCol.Position = tc.structPos
			desc, err := DescriptorFromUCColumns([]UcColumn{mapCol, structCol}, "Message")
			if err != nil {
				t.Fatalf("DescriptorFromUCColumns() error = %v", err)
			}
			if got := fieldByName(t, desc, "tags").GetTypeName(); got != "TagsEntry" {
				t.Fatalf("map entry name = %q, want TagsEntry", got)
			}
			if got := fieldByName(t, desc, "tags_entry").GetTypeName(); got != "TagsEntry2" {
				t.Fatalf("struct type name = %q, want TagsEntry2", got)
			}
			if _, err := protodesc.NewFile(&descriptorpb.FileDescriptorProto{
				Name:        proto.String("map_collision_test.proto"),
				Syntax:      proto.String("proto2"),
				MessageType: []*descriptorpb.DescriptorProto{desc},
			}, nil); err != nil {
				t.Fatalf("generated descriptor is invalid: %v", err)
			}
		})
	}
}

// Two map columns whose entries get one name share the entry when the protobuf
// entry is the same. The null flags do not change the entry, so a difference
// in them, also inside the map values, still shares it.
func TestDescriptorFromUCColumns_SharesCompatibleMapEntryNameCollision(t *testing.T) {
	structValue := func(containsNull, nullable bool) string {
		return fmt.Sprintf(`{"type":"map","keyType":"string","valueType":{"type":"struct","fields":[`+
			`{"name":"tags","type":{"type":"array","elementType":"long","containsNull":%t},"nullable":%t}]},`+
			`"valueContainsNull":false}`, containsNull, nullable)
	}
	for _, tc := range []struct {
		name         string
		first, other string
	}{
		{
			"same flags",
			`{"type":"map","keyType":"string","valueType":"integer","valueContainsNull":false}`,
			`{"type":"map","keyType":"string","valueType":"integer","valueContainsNull":false}`,
		},
		{
			"different valueContainsNull",
			`{"type":"map","keyType":"string","valueType":"integer","valueContainsNull":false}`,
			`{"type":"map","keyType":"string","valueType":"integer","valueContainsNull":true}`,
		},
		{"different containsNull inside the values", structValue(false, true), structValue(true, true)},
		// An array field is repeated whether or not it is nullable.
		{"different nullable on an array inside the values", structValue(false, true), structValue(false, false)},
		// LONG and TIMESTAMP values are both int64 in the descriptor.
		{
			"same protobuf value type",
			`{"type":"map","keyType":"string","valueType":"long","valueContainsNull":false}`,
			`{"type":"map","keyType":"string","valueType":"timestamp","valueContainsNull":false}`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			desc, err := DescriptorFromUCColumns([]UcColumn{
				{Name: "a_b", TypeName: "MAP", TypeJSON: tc.first, Position: 0},
				{Name: "a__b", TypeName: "MAP", TypeJSON: tc.other, Position: 1},
			}, "Message")
			if err != nil {
				t.Fatalf("DescriptorFromUCColumns() error = %v", err)
			}
			if got := fieldByName(t, desc, "a_b").GetTypeName(); got != "ABEntry" {
				t.Fatalf("a_b entry name = %q, want ABEntry", got)
			}
			if got := fieldByName(t, desc, "a__b").GetTypeName(); got != "ABEntry" {
				t.Fatalf("a__b entry name = %q, want ABEntry", got)
			}
			if _, err := protodesc.NewFile(&descriptorpb.FileDescriptorProto{
				Name:        proto.String("map_entry_collision_test.proto"),
				Syntax:      proto.String("proto2"),
				MessageType: []*descriptorpb.DescriptorProto{desc},
			}, nil); err != nil {
				t.Fatalf("generated descriptor is invalid: %v", err)
			}
		})
	}
}

func TestDescriptorFromUCColumns_RejectsIncompatibleMapEntryNameCollision(t *testing.T) {
	structValue := func(nullable bool) string {
		return fmt.Sprintf(`{"type":"map","keyType":"string","valueType":{"type":"struct","fields":[`+
			`{"name":"id","type":"long","nullable":%t}]},"valueContainsNull":false}`, nullable)
	}
	for _, tc := range []struct {
		name         string
		first, other string
	}{
		{
			"different value types",
			`{"type":"map","keyType":"string","valueType":"integer","valueContainsNull":false}`,
			`{"type":"map","keyType":"string","valueType":"string","valueContainsNull":false}`,
		},
		// A nullable scalar field is optional, a non-nullable one is required.
		{"different nullable on a scalar inside the values", structValue(true), structValue(false)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := DescriptorFromUCColumns([]UcColumn{
				{Name: "a_b", TypeName: "MAP", TypeJSON: tc.first, Position: 0},
				{Name: "a__b", TypeName: "MAP", TypeJSON: tc.other, Position: 1},
			}, "Message")
			if err == nil ||
				!strings.Contains(err.Error(), `incompatible protobuf entries named "ABEntry"`) ||
				!strings.Contains(err.Error(), `"a_b"`) ||
				!strings.Contains(err.Error(), `"a__b"`) {
				t.Fatalf("collision error = %v, want both map field names", err)
			}
		})
	}
}

func TestDescriptorFromUCColumns_RejectsInvalidFieldNumbers(t *testing.T) {
	tests := []struct {
		name     string
		position int32
		want     string
	}{
		{name: "overflow", position: int32(1<<31 - 1), want: "valid range"},
		{name: "above protobuf maximum", position: 536_870_911, want: "valid range"},
		{name: "reserved range", position: 18_999, want: "reserved protobuf number 19000"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := DescriptorFromUCColumns([]UcColumn{{
				Name:     "value",
				TypeName: "STRING",
				Position: tc.position,
			}}, "Message")
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("field-number error = %v, want %q", err, tc.want)
			}
		})
	}

	_, err := DescriptorFromUCColumns([]UcColumn{
		{Name: "first", TypeName: "STRING", Position: 0},
		{Name: "second", TypeName: "STRING", Position: 0},
	}, "Message")
	if err == nil ||
		!strings.Contains(err.Error(), `"first"`) ||
		!strings.Contains(err.Error(), `"second"`) {
		t.Fatalf("duplicate-number error = %v, want both column names", err)
	}
}

func TestDescriptorFromUCColumns_InvalidName(t *testing.T) {
	_, err := DescriptorFromUCColumns([]UcColumn{
		{Name: "bad-name", TypeName: "STRING", Position: 0},
	}, "M")
	if err == nil {
		t.Fatalf("expected error for invalid field name")
	}
}

func TestDescriptorFromUCColumns_NestedArrayRejected(t *testing.T) {
	_, err := DescriptorFromUCColumns([]UcColumn{
		{
			Name:     "nested",
			TypeName: "ARRAY",
			TypeJSON: `{"name":"nested","type":{"type":"array","elementType":{"type":"array","elementType":"long","containsNull":false},"containsNull":false}}`,
			Position: 0,
		},
	}, "M")
	if err == nil {
		t.Fatalf("expected error for nested arrays")
	}
}

func TestUcColumnNullableJSONDefault(t *testing.T) {
	tests := []struct {
		name string
		raw  string
		want bool
	}{
		{name: "absent", raw: `{"name":"id","type_name":"LONG","position":0}`, want: true},
		{name: "true", raw: `{"name":"id","type_name":"LONG","nullable":true,"position":0}`, want: true},
		{name: "false", raw: `{"name":"id","type_name":"LONG","nullable":false,"position":0}`, want: false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var column UcColumn
			if err := json.Unmarshal([]byte(tc.raw), &column); err != nil {
				t.Fatalf("Unmarshal() error = %v", err)
			}
			if column.Nullable != tc.want {
				t.Fatalf("Nullable = %v, want %v", column.Nullable, tc.want)
			}
		})
	}
}

func TestDescriptorFromUCColumns_AllPrimitiveAliases(t *testing.T) {
	tests := []struct {
		typeName string
		want     descriptorpb.FieldDescriptorProto_Type
	}{
		{typeName: "STRING", want: descriptorpb.FieldDescriptorProto_TYPE_STRING},
		{typeName: "VARIANT", want: descriptorpb.FieldDescriptorProto_TYPE_STRING},
		{typeName: "DECIMAL", want: descriptorpb.FieldDescriptorProto_TYPE_STRING},
		{typeName: "LONG", want: descriptorpb.FieldDescriptorProto_TYPE_INT64},
		{typeName: "BIGINT", want: descriptorpb.FieldDescriptorProto_TYPE_INT64},
		{typeName: "INT", want: descriptorpb.FieldDescriptorProto_TYPE_INT32},
		{typeName: "INTEGER", want: descriptorpb.FieldDescriptorProto_TYPE_INT32},
		{typeName: "SHORT", want: descriptorpb.FieldDescriptorProto_TYPE_INT32},
		{typeName: "SMALLINT", want: descriptorpb.FieldDescriptorProto_TYPE_INT32},
		{typeName: "BYTE", want: descriptorpb.FieldDescriptorProto_TYPE_INT32},
		{typeName: "TINYINT", want: descriptorpb.FieldDescriptorProto_TYPE_INT32},
		{typeName: "DOUBLE", want: descriptorpb.FieldDescriptorProto_TYPE_DOUBLE},
		{typeName: "FLOAT", want: descriptorpb.FieldDescriptorProto_TYPE_FLOAT},
		{typeName: "BOOLEAN", want: descriptorpb.FieldDescriptorProto_TYPE_BOOL},
		{typeName: "BOOL", want: descriptorpb.FieldDescriptorProto_TYPE_BOOL},
		{typeName: "BINARY", want: descriptorpb.FieldDescriptorProto_TYPE_BYTES},
		{typeName: "TIMESTAMP", want: descriptorpb.FieldDescriptorProto_TYPE_INT64},
		{typeName: "TIMESTAMP_NTZ", want: descriptorpb.FieldDescriptorProto_TYPE_INT64},
		{typeName: "DATE", want: descriptorpb.FieldDescriptorProto_TYPE_INT32},
	}
	for _, tc := range tests {
		t.Run(tc.typeName, func(t *testing.T) {
			desc, err := DescriptorFromUCColumns(
				[]UcColumn{{Name: "value", TypeName: tc.typeName, Nullable: true}},
				"Message",
			)
			if err != nil {
				t.Fatalf("DescriptorFromUCColumns() error = %v", err)
			}
			if got := desc.GetField()[0].GetType(); got != tc.want {
				t.Fatalf("type = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestDescriptorFromUCColumns_PreservesPositionGaps(t *testing.T) {
	desc, err := DescriptorFromUCColumns([]UcColumn{
		{Name: "first", TypeName: "STRING", Nullable: true, Position: 0},
		{Name: "fifth", TypeName: "STRING", Nullable: true, Position: 4},
	}, "Message")
	if err != nil {
		t.Fatalf("DescriptorFromUCColumns() error = %v", err)
	}
	if got := fieldByName(t, desc, "fifth").GetNumber(); got != 5 {
		t.Fatalf("fifth field number = %d, want 5", got)
	}
}

func TestDescriptorFromUCColumns_MapAndNestedVariant(t *testing.T) {
	desc, err := DescriptorFromUCColumns([]UcColumn{
		{
			Name:     "payload",
			TypeName: "STRUCT",
			TypeJSON: `{"type":"struct","fields":[` +
				`{"name":"variant","type":"variant","nullable":true},` +
				`{"name":"attributes","type":{"type":"map","keyType":"string","valueType":"integer","valueContainsNull":false},"nullable":false}` +
				`]}`,
			Nullable: true,
			Position: 0,
		},
	}, "Message")
	if err != nil {
		t.Fatalf("DescriptorFromUCColumns() error = %v", err)
	}
	payloadName := fieldByName(t, desc, "payload").GetTypeName()
	var payload *descriptorpb.DescriptorProto
	for _, nested := range desc.GetNestedType() {
		if nested.GetName() == payloadName {
			payload = nested
		}
	}
	if payload == nil {
		t.Fatalf("nested payload %q not found", payloadName)
	}
	if got := fieldByName(t, payload, "variant").GetType(); got != descriptorpb.FieldDescriptorProto_TYPE_STRING {
		t.Fatalf("variant type = %v, want string", got)
	}
	entryName := fieldByName(t, payload, "attributes").GetTypeName()
	var entry *descriptorpb.DescriptorProto
	for _, nested := range payload.GetNestedType() {
		if nested.GetName() == entryName {
			entry = nested
		}
	}
	if entry == nil || !entry.GetOptions().GetMapEntry() {
		t.Fatalf("map entry %q missing or not marked map_entry", entryName)
	}
	if _, err := protodesc.NewFile(&descriptorpb.FileDescriptorProto{
		Name:        proto.String("schema_test.proto"),
		Syntax:      proto.String("proto2"),
		MessageType: []*descriptorpb.DescriptorProto{desc},
	}, nil); err != nil {
		t.Fatalf("generated descriptor is invalid: %v", err)
	}
}

func TestDescriptorFromUCColumns_RejectsMapKeyAndDeepNesting(t *testing.T) {
	_, err := DescriptorFromUCColumns([]UcColumn{{
		Name:     "bad",
		TypeName: "MAP",
		TypeJSON: `{"type":"map","keyType":"double","valueType":"integer","valueContainsNull":false}`,
	}}, "Message")
	if err == nil {
		t.Fatal("expected unsupported map key error")
	}

	deep := `"integer"`
	for range maxNestingDepth + 2 {
		deep = `{"type":"array","elementType":` + deep + `,"containsNull":false}`
	}
	_, err = DescriptorFromUCColumns([]UcColumn{{
		Name:     "deep",
		TypeName: "ARRAY",
		TypeJSON: deep,
	}}, "Message")
	if err == nil || !strings.Contains(err.Error(), "maximum depth") {
		t.Fatalf("deep nesting error = %v, want maximum depth", err)
	}
}

func TestDescriptorFromUCSchema_DerivesName(t *testing.T) {
	desc, err := DescriptorFromUCSchema(&UcTableSchema{
		Name:       "events",
		SchemaName: "analytics",
		Columns: []UcColumn{
			{Name: "id", TypeName: "LONG", Nullable: false, Position: 0},
		},
	})
	if err != nil {
		t.Fatalf("DescriptorFromUCSchema() error = %v", err)
	}
	if got := desc.GetName(); got != "AnalyticsEvents" {
		t.Fatalf("message name = %q, want AnalyticsEvents", got)
	}
}

func TestDescriptorFromUCColumns_NullableArray(t *testing.T) {
	column := UcColumn{Name: "tags", TypeName: "ARRAY", Nullable: true,
		TypeJSON: `{"type":"array","elementType":"long","containsNull":true}`}
	desc, err := DescriptorFromUCColumns([]UcColumn{column}, "Message")
	if err != nil {
		t.Fatalf("DescriptorFromUCColumns() error = %v", err)
	}
	field := fieldByName(t, desc, "tags")
	if field.GetLabel() != descriptorpb.FieldDescriptorProto_LABEL_REPEATED || field.GetType() != descriptorpb.FieldDescriptorProto_TYPE_INT64 {
		t.Fatalf("array field = %v, want repeated int64", field)
	}
}
