package zerobus

import (
	"errors"
	"runtime/cgo"
	"testing"
	"unsafe"
)

type sizeTestHeaders struct{ size, headers, count, err uintptr }
type sizeTestToken struct {
	size, token, err uintptr
	retryable        byte
	reserved         [7]byte
}
type sizeTestProvider struct{ calls int }

func (p *sizeTestProvider) GetHeaders() (map[string]string, error) {
	p.calls++
	return map[string]string{}, nil
}

func TestHeadersCallbackSizeAndWriteBack(t *testing.T) {
	for name, call := range map[string]func(uintptr, unsafe.Pointer){"grpc": ffiTestHeadersCallback, "arrow": ffiTestArrowHeadersCallback} {
		t.Run(name, func(t *testing.T) {
			full := unsafe.Sizeof(sizeTestHeaders{})
			for _, size := range []uintptr{0, unsafe.Sizeof(uintptr(0)), full - 1, full, 4096, 4097, ^uintptr(0)} {
				p := &sizeTestProvider{}
				h := cgo.NewHandle(p)
				buf := struct {
					out   sizeTestHeaders
					guard [16]byte
				}{out: sizeTestHeaders{size: size}}
				for i := range buf.guard {
					buf.guard[i] = 0xa5
				}
				call(uintptr(h), unsafe.Pointer(&buf.out))
				h.Delete()
				want := size
				if want > full {
					want = full
				}
				if buf.out.size != want {
					t.Errorf("size %d: wrote size %d, want %d", size, buf.out.size, want)
				}
				calls := 0
				if size >= full {
					calls = 1
				}
				if p.calls != calls {
					t.Errorf("size %d: calls = %d, want %d", size, p.calls, calls)
				}
				for _, b := range buf.guard {
					if b != 0xa5 {
						t.Fatalf("size %d: wrote past buffer", size)
					}
				}
			}
		})
	}
}

func TestIdpTokenCallbackSizeAndWriteBack(t *testing.T) {
	for name, call := range map[string]func(uintptr, unsafe.Pointer){"grpc": ffiTestIdpTokenCallback, "arrow": ffiTestArrowIdpTokenCallback} {
		t.Run(name, func(t *testing.T) {
			full := unsafe.Sizeof(sizeTestToken{})
			minSize := unsafe.Offsetof(sizeTestToken{}.retryable) + 1
			for _, size := range []uintptr{0, unsafe.Sizeof(uintptr(0)), minSize - 1, minSize, full, 4096, 4097, ^uintptr(0)} {
				calls := 0
				supplier := &FederatedToken{supplier: func() (string, error) { calls++; return "token", nil }}
				h := cgo.NewHandle(supplier)
				buf := struct {
					out   sizeTestToken
					guard [16]byte
				}{out: sizeTestToken{size: size}}
				for i := range buf.guard {
					buf.guard[i] = 0xa5
				}
				call(uintptr(h), unsafe.Pointer(&buf.out))
				h.Delete()
				want := size
				if want > full {
					want = full
				}
				if buf.out.size != want {
					t.Errorf("size %d: wrote size %d, want %d", size, buf.out.size, want)
				}
				wantCalls := 0
				if size >= minSize {
					wantCalls = 1
				}
				if calls != wantCalls {
					t.Errorf("size %d: calls = %d, want %d", size, calls, wantCalls)
				}
				got, message, retryable := ffiTestTakeIdpToken(unsafe.Pointer(&buf.out))
				if wantCalls == 1 && (got != "token" || message != "" || retryable) {
					t.Errorf("size %d: token = %q, error = %q, retryable = %v", size, got, message, retryable)
				}
				for _, b := range buf.guard {
					if b != 0xa5 {
						t.Fatalf("size %d: wrote past buffer", size)
					}
				}
			}
		})
	}
}

func TestIdpTokenCallbackRetryableError(t *testing.T) {
	for name, call := range map[string]func(uintptr, unsafe.Pointer){"grpc": ffiTestIdpTokenCallback, "arrow": ffiTestArrowIdpTokenCallback} {
		t.Run(name, func(t *testing.T) {
			supplier := &FederatedToken{supplier: func() (string, error) { return "", errors.New("temporary") }}
			h := cgo.NewHandle(supplier)
			out := sizeTestToken{size: unsafe.Offsetof(sizeTestToken{}.retryable) + 1}
			call(uintptr(h), unsafe.Pointer(&out))
			h.Delete()
			token, message, retryable := ffiTestTakeIdpToken(unsafe.Pointer(&out))
			if token != "" || message != "temporary" || !retryable {
				t.Errorf("token = %q, error = %q, retryable = %v", token, message, retryable)
			}
		})
	}
}
