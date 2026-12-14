// Logical record -> SDK-native record conversion: the only place this harness
// understands record bodies. EncodeJsonRecord produces protobuf wire bytes that
// the SDK ingests.
#ifndef ZB_HARNESS_RECORDS_HPP
#define ZB_HARNESS_RECORDS_HPP

#include <cstdint>
#include <memory>
#include <string>
#include <vector>

namespace google::protobuf {
class Descriptor;
class DescriptorPool;
class DynamicMessageFactory;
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

  // Parses record_json (a JSON object, canonical protobuf-JSON) into a message
  // of this schema and serializes it. Unknown fields are rejected, so a fixture
  // typo fails loudly. Returns false and sets *error on failure.
  bool EncodeJsonRecord(const std::string& record_json,
                        std::vector<std::uint8_t>* proto_bytes,
                        std::string* error) const;

 private:
  RecordSchema();

  // Declaration order matters: the factory references the pool, so it must be
  // destroyed first.
  std::unique_ptr<google::protobuf::DescriptorPool> pool_;
  const google::protobuf::Descriptor* descriptor_ = nullptr;
  std::unique_ptr<google::protobuf::DynamicMessageFactory> factory_;
};

}  // namespace zb_harness

#endif  // ZB_HARNESS_RECORDS_HPP
