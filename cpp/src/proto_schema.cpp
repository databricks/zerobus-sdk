// Implementation of ProtoSchema (declared in zerobus/proto_schema.hpp).
//
// Wraps the zerobus_proto_schema_* C FFI: from_uc_json builds the schema handle
// from Unity Catalog table metadata, descriptor_bytes copies out the borrowed
// descriptor bytes, and encode_json copies out (then frees, via
// zerobus_free_proto_bytes) the FFI-allocated protobuf buffer. Public API
// documentation lives on the header.
#include "zerobus/proto_schema.hpp"

#include <utility>

#include "detail/ffi_util.hpp"

namespace zerobus {

namespace {

// Releases the proto-bytes buffer that zerobus_proto_schema_encode_json
// transfers to us, on scope exit. This guarantees the FFI allocation is freed
// on every path — including if copying the bytes into the result vector throws
// (e.g. std::bad_alloc) — rather than only on the straight-line return.
struct ProtoBytesGuard {
  std::uint8_t* data;
  std::uintptr_t len;
  ~ProtoBytesGuard() { zerobus_free_proto_bytes(data, len); }
  ProtoBytesGuard(const ProtoBytesGuard&) = delete;
  ProtoBytesGuard& operator=(const ProtoBytesGuard&) = delete;
};

}  // namespace

// Build the schema handle from Unity Catalog table metadata JSON. A null handle
// signals failure; throw the FFI's error if it set one, else a generic message.
ProtoSchema ProtoSchema::from_uc_json(const std::string& uc_table_json) {
  // May be the program's first FFI call, before any SdkBuilder.
  detail::ensure_ffi_abi();
  detail::ResultGuard guard;
  CZerobusProtoSchema* handle = zerobus_proto_schema_from_uc_json(
      detail::checked_c_str(uc_table_json, "UC table JSON"), guard.ptr());
  if (handle == nullptr) {
    guard.throw_if_error();
    throw ZerobusException("failed to build proto schema from UC JSON", false);
  }
  return ProtoSchema(handle);
}

// Free the Rust-owned schema handle.
ProtoSchema::~ProtoSchema() {
  if (handle_ != nullptr) {
    zerobus_proto_schema_free(handle_);
    handle_ = nullptr;
  }
}

// Handle-stealing move; the source is nulled so the handle is freed once.
ProtoSchema::ProtoSchema(ProtoSchema&& other) noexcept
    : handle_(other.handle_) {
  other.handle_ = nullptr;
}

ProtoSchema& ProtoSchema::operator=(ProtoSchema&& other) noexcept {
  if (this != &other) {
    if (handle_ != nullptr) {
      zerobus_proto_schema_free(handle_);
    }
    handle_ = other.handle_;
    other.handle_ = nullptr;
  }
  return *this;
}

// Return the table's serialized DescriptorProto. The FFI hands back a pointer
// borrowed from the schema (not a fresh allocation), so this copies it into an
// owned vector and there is nothing to free. An empty/absent descriptor yields
// an empty vector. Const and safe to call from concurrent readers.
std::vector<std::uint8_t> ProtoSchema::descriptor_bytes() const {
  std::uintptr_t len = 0;
  const std::uint8_t* bytes =
      zerobus_proto_schema_descriptor_bytes(handle_, &len);
  if (bytes == nullptr || len == 0) {
    return {};
  }
  // Copy out of the SDK-owned buffer; the borrow is only valid until free.
  return std::vector<std::uint8_t>(bytes, bytes + len);
}

// Encode one JSON record to protobuf bytes using this schema. Unlike
// descriptor_bytes(), the FFI allocates the output buffer and transfers
// ownership, so we copy it out and then release it with
// zerobus_free_proto_bytes (even on the empty-result path). A false return
// means encoding failed.
std::vector<std::uint8_t> ProtoSchema::encode_json(
    const std::string& record_json) const {
  detail::ResultGuard guard;
  std::uint8_t* out_data = nullptr;
  std::uintptr_t out_len = 0;
  bool ok = zerobus_proto_schema_encode_json(
      handle_, detail::checked_c_str(record_json, "JSON record"), &out_data,
      &out_len, guard.ptr());
  if (!ok) {
    guard.throw_if_error();
    throw ZerobusException("failed to encode JSON record", false);
  }
  // Own the transferred buffer before the copy, so it is freed even if assign
  // throws. Frees on the empty-result path too (zerobus_free_proto_bytes
  // tolerates a null pointer / zero length).
  ProtoBytesGuard bytes_guard{out_data, out_len};
  std::vector<std::uint8_t> result;
  if (out_data != nullptr && out_len > 0) {
    result.assign(out_data, out_data + out_len);
  }
  return result;
}

}  // namespace zerobus
