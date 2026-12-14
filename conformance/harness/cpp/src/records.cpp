#include "records.hpp"

#include <google/protobuf/descriptor.h>
#include <google/protobuf/descriptor.pb.h>
#include <google/protobuf/dynamic_message.h>
#include <google/protobuf/message.h>
#include <google/protobuf/util/json_util.h>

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
  schema->factory_ =
      std::make_unique<google::protobuf::DynamicMessageFactory>(schema->pool_.get());
  return schema;
}

std::string RecordSchema::DescriptorProtoBytes() const {
  google::protobuf::DescriptorProto proto;
  descriptor_->CopyTo(&proto);
  return proto.SerializeAsString();
}

bool RecordSchema::EncodeJsonRecord(const std::string& record_json,
                                    std::vector<std::uint8_t>* proto_bytes,
                                    std::string* error) const {
  std::unique_ptr<google::protobuf::Message> message(
      factory_->GetPrototype(descriptor_)->New());

  // Default options: unknown fields are an error (matches the Rust harness).
  google::protobuf::util::JsonParseOptions options;
  // Deduce the status type: protobuf < 22 returns google::protobuf::util::Status, protobuf >= 22
  // (the Abseil cutover) returns absl::Status. Both have ok() and ToString().
  const auto status =
      google::protobuf::util::JsonStringToMessage(record_json, message.get(), options);
  if (!status.ok()) {
    *error = "record_json does not match the schema: " + status.ToString();
    return false;
  }

  std::string bytes;
  if (!message->SerializeToString(&bytes)) {
    *error = "failed to serialize record";
    return false;
  }
  proto_bytes->assign(bytes.begin(), bytes.end());
  return true;
}

}  // namespace zb_harness
