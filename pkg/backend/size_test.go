package backend

import (
	"testing"
	"unsafe"
)

// spec: A copied Graphite backend handle occupies at most 24 bytes.
func TestPerfBackendStaysSmall(t *testing.T) {
	if s := unsafe.Sizeof(Backend{}); s > 24 {
		t.Fatalf("Backend is %d bytes; keep per-backend state behind the pointer", s)
	}
}
