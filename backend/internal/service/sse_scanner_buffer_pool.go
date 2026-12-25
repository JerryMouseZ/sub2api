package service

import "sync"

const sseScannerBuf64KSize = 64 * 1024

type sseScannerBuf64K [sseScannerBuf64KSize]byte

var sseScannerBuf64KPool = sync.Pool{
	New: func() any {
		return new(sseScannerBuf64K)
	},
}

func getSSEScannerBuf64K() *sseScannerBuf64K {
	v := sseScannerBuf64KPool.Get()
	buf, ok := v.(*sseScannerBuf64K)
	if !ok || buf == nil {
		return new(sseScannerBuf64K)
	}
	return buf
}

func putSSEScannerBuf64K(buf *sseScannerBuf64K) {
	if buf == nil {
		return
	}
	sseScannerBuf64KPool.Put(buf)
}

// Large scanner lines still grow to the configured upstream limit. The Chat
// bridge owns an ordinary-size read window, not 64 KiB per in-flight stream.
// Never put a dynamically grown buffer (potentially many MiB) in this pool.
type chatSSEStartBuffer [4096]byte

var chatSSEStartBuffers = sync.Pool{New: func() any { return new(chatSSEStartBuffer) }}
