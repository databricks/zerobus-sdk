// Logical record -> SDK-native payload: the only place this harness understands record
// bodies. The pure-Go SDK's proto stream takes pre-encoded bytes, so proto records are
// forwarded verbatim (see harness.go); JSON streams pass record_json through as-is.
package main

import (
	"fmt"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/descriptorpb"
)

// descriptorFromBytes resolves the first message in a serialized FileDescriptorProto.
func descriptorFromBytes(raw []byte) (protoreflect.MessageDescriptor, error) {
	var fd descriptorpb.FileDescriptorProto
	if err := proto.Unmarshal(raw, &fd); err != nil {
		return nil, fmt.Errorf("file_descriptor_proto_bytes is not a FileDescriptorProto: %w", err)
	}
	file, err := protodesc.NewFile(&fd, nil)
	if err != nil {
		return nil, fmt.Errorf("descriptor does not resolve: %w", err)
	}
	if file.Messages().Len() == 0 {
		return nil, fmt.Errorf("file descriptor has no top-level message")
	}
	return file.Messages().Get(0), nil
}

// jsonRecordPayload returns record_json's bytes unchanged, for a JSON stream. The SDK
// validates the payload itself.
func jsonRecordPayload(recordJSON string) []byte {
	return []byte(recordJSON)
}
