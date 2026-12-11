// Covers to_c(ArrowStreamOptions)'s client-side validation and optional-field
// handling: the stream_paused_max_wait_time_ms presence mapping and full
// uint64_t range, the max_inflight_batches == 0 rejection, and the ZSTD
// ipc_compression default (arrow_config_defaults_test only checks that the C++
// and FFI defaults match).

#include <cstdint>
#include <cstdio>
#include <limits>
#include <optional>

#include "detail/config_convert.hpp"
#include "zerobus/error.hpp"

namespace {

int g_failures = 0;

void fail(const char* msg) {
  std::fprintf(stderr, "FAIL: %s\n", msg);
  ++g_failures;
}

}  // namespace

int main() {
  // A set value round-trips unchanged.
  {
    zerobus::ArrowStreamOptions opts{};
    opts.stream_paused_max_wait_time_ms = 5000;
    const zerobus::CArrowStreamConfigurationOptions c =
        zerobus::detail::to_c(opts);
    if (!c.has_stream_paused_max_wait_time_ms ||
        c.stream_paused_max_wait_time_ms != 5000) {
      fail("set stream_paused_max_wait_time_ms did not round-trip to 5000");
    }
  }

  // nullopt leaves the presence flag clear so the core uses its default.
  {
    zerobus::ArrowStreamOptions opts{};  // stream_paused_max_wait_time_ms unset
    const zerobus::CArrowStreamConfigurationOptions c =
        zerobus::detail::to_c(opts);
    if (c.has_stream_paused_max_wait_time_ms ||
        c.stream_paused_max_wait_time_ms != 0) {
      fail("nullopt stream_paused_max_wait_time_ms did not map to unset");
    }
  }

  // The full unsigned range is available after removing the sentinel.
  {
    zerobus::ArrowStreamOptions opts{};
    opts.stream_paused_max_wait_time_ms =
        std::numeric_limits<std::uint64_t>::max();
    const zerobus::CArrowStreamConfigurationOptions c =
        zerobus::detail::to_c(opts);
    if (!c.has_stream_paused_max_wait_time_ms ||
        c.stream_paused_max_wait_time_ms !=
            std::numeric_limits<std::uint64_t>::max()) {
      fail("UINT64_MAX stream_paused_max_wait_time_ms did not round-trip");
    }
  }

  // max_inflight_batches == 0 must be rejected client-side: the core builds a
  // bounded Tokio channel with this capacity, which panics on 0.
  {
    zerobus::ArrowStreamOptions opts{};
    opts.max_inflight_batches = 0;
    bool threw = false;
    try {
      zerobus::detail::to_c(opts);
    } catch (const zerobus::ZerobusException&) {
      threw = true;
    }
    if (!threw) {
      fail("max_inflight_batches == 0 was NOT rejected");
    }
  }

  // ipc_compression defaults to ZSTD (1); NoCompression maps to -1.
  {
    const zerobus::CArrowStreamConfigurationOptions c =
        zerobus::detail::to_c(zerobus::ArrowStreamOptions{});
    if (c.ipc_compression != 1) {
      fail("default ipc_compression did not map to 1 (ZSTD)");
    }
  }
  {
    zerobus::ArrowStreamOptions opts{};
    opts.ipc_compression = zerobus::IpcCompression::NoCompression;
    const zerobus::CArrowStreamConfigurationOptions c =
        zerobus::detail::to_c(opts);
    if (c.ipc_compression != -1) {
      fail("NoCompression ipc_compression did not map to -1");
    }
  }

  // A positive max_inflight_batches round-trips unchanged.
  {
    zerobus::ArrowStreamOptions opts{};
    opts.max_inflight_batches = 42;
    const zerobus::CArrowStreamConfigurationOptions c =
        zerobus::detail::to_c(opts);
    if (c.max_inflight_batches != 42) {
      fail("set max_inflight_batches did not round-trip to 42");
    }
  }

  if (g_failures != 0) {
    std::fprintf(stderr, "%d check(s) failed.\n", g_failures);
    return 1;
  }
  std::printf("arrow config conversion handles the optional wait-time field\n");
  return 0;
}
