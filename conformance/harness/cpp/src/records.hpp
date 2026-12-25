// Resolves a record schema from a serialized FileDescriptorProto and exposes the
// bare message descriptor the SDK needs at stream creation. The C++ SDK ingests
// pre-encoded proto bytes, so this harness never encodes records itself.
#ifndef ZB_HARNESS_RECORDS_HPP
#define ZB_HARNESS_RECORDS_HPP

#include <memory>
#include <string>

namespace google::protobuf {
class Descriptor;
class DescriptorPool;
}  // namespace google::protobuf

namespace zb_harness {

class RecordSchema {
 public:
  // Resolve the first message in a serialized google.protobuf.FileDescriptorProto.
  static std::unique_ptr<RecordSchema> FromFileDescriptorProto(
      const std::string& file_descriptor_proto_bytes, std::string* error);

  // The SDK requires the bare message descriptor.
  std::string DescriptorProtoBytes() const;

  ~RecordSchema();
  RecordSchema(const RecordSchema&) = delete;
  RecordSchema& operator=(const RecordSchema&) = delete;

 private:
  RecordSchema();

  std::unique_ptr<google::protobuf::DescriptorPool> pool_;
  const google::protobuf::Descriptor* descriptor_ = nullptr;
};

}  // namespace zb_harness

#endif  // ZB_HARNESS_RECORDS_HPP
