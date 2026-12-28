#include "records.hpp"

#include <google/protobuf/descriptor.h>
#include <google/protobuf/descriptor.pb.h>

namespace zb_harness {

RecordSchema::RecordSchema()
    : pool_(std::make_unique<google::protobuf::DescriptorPool>()) {}

RecordSchema::~RecordSchema() = default;

std::unique_ptr<RecordSchema> RecordSchema::FromFileDescriptorProto(
    const std::string& file_descriptor_proto_bytes, std::string* error) {
  google::protobuf::FileDescriptorProto file_proto;
  if (!file_proto.ParseFromString(file_descriptor_proto_bytes)) {
    *error = "file_descriptor_proto_bytes is not a FileDescriptorProto";
    return nullptr;
  }

  std::unique_ptr<RecordSchema> schema(new RecordSchema());
  const google::protobuf::FileDescriptor* file =
      schema->pool_->BuildFile(file_proto);
  if (file == nullptr || file->message_type_count() == 0) {
    *error = "file_descriptor_proto_bytes does not describe a valid message";
    return nullptr;
  }
  schema->descriptor_ = file->message_type(0);
  return schema;
}

std::string RecordSchema::DescriptorProtoBytes() const {
  google::protobuf::DescriptorProto proto;
  descriptor_->CopyTo(&proto);
  return proto.SerializeAsString();
}

}  // namespace zb_harness
