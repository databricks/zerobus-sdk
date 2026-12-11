package zerobus

import (
	"testing"
	"unsafe"
)

func TestArrowConfigIPCCompressionDefaultsToZstd(t *testing.T) {
	cases := []struct {
		name string
		opts *ArrowStreamConfigurationOptions
		want int32
	}{
		{"nil options", nil, 1},
		{"default options", DefaultArrowStreamConfigurationOptions(), 1},
		{"zero value", &ArrowStreamConfigurationOptions{}, 1},
		{"explicit zstd", &ArrowStreamConfigurationOptions{IPCCompression: IPCCompressionZstd}, 1},
		{"lz4 frame", &ArrowStreamConfigurationOptions{IPCCompression: IPCCompressionLZ4Frame}, 0},
		{"none", &ArrowStreamConfigurationOptions{IPCCompression: IPCCompressionNone}, -1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := convertArrowConfigToC(tc.opts)
			if got := int32(c.ipc_compression); got != tc.want {
				t.Errorf("ipc_compression = %d, want %d", got, tc.want)
			}
			if got, want := uintptr(c.struct_size), unsafe.Sizeof(c); got != want {
				t.Errorf("struct_size = %d, want %d", got, want)
			}
		})
	}
}

func TestArrowConfigPauseWaitPresenceMapsToC(t *testing.T) {
	unset := convertArrowConfigToC(&ArrowStreamConfigurationOptions{})
	if unset.has_stream_paused_max_wait_time_ms {
		t.Fatal("unset stream paused wait has its presence flag set")
	}

	wait := uint64(42)
	set := convertArrowConfigToC(&ArrowStreamConfigurationOptions{
		StreamPausedMaxWaitTimeMs: &wait,
	})
	if !set.has_stream_paused_max_wait_time_ms || uint64(set.stream_paused_max_wait_time_ms) != wait {
		t.Fatalf("set stream paused wait mapped to has=%t value=%d", set.has_stream_paused_max_wait_time_ms, set.stream_paused_max_wait_time_ms)
	}
}
