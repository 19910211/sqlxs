package sqlxs

import (
	"math/bits"
	"sync"
	"unsafe"
)

const maxPoolSize = 1 << 20 // 1MiB

var pools sync.Map // capacity -> *sync.Pool

// BodyBuffer is a pooled byte slice used for SQL assembly.
type BodyBuffer []byte

func (b *BodyBuffer) Write(p []byte) (n int, err error) {
	*b = append(*b, p...)
	return len(p), nil
}

func (b *BodyBuffer) WriteString(s string) (n int, err error) {
	*b = append(*b, s...)
	return len(s), nil
}

func (b BodyBuffer) UnsafeString() string {
	return *(*string)(unsafe.Pointer(&b))
}

// GetBuf returns a pooled buffer with at least size capacity (len==0).
func GetBuf(size int) BodyBuffer {
	capSize := nextPowerOfTwo(size)
	if capSize > maxPoolSize {
		return make([]byte, 0, size)
	}
	if p, ok := pools.Load(capSize); ok {
		return p.(*sync.Pool).Get().([]byte)
	}
	pool := &sync.Pool{New: func() any { return make([]byte, 0, capSize) }}
	if actual, loaded := pools.LoadOrStore(capSize, pool); loaded {
		pool = actual.(*sync.Pool)
	}
	return pool.Get().([]byte)
}

// PutBuf returns a buffer to the pool.
func PutBuf(b BodyBuffer) {
	c := cap(b)
	if c == 0 || c > maxPoolSize || c != nextPowerOfTwo(c) {
		return
	}
	if p, ok := pools.Load(c); ok {
		p.(*sync.Pool).Put(b[:0])
	}
}

func nextPowerOfTwo(n int) int {
	if n <= 0 {
		return 1
	}
	return 1 << bits.Len(uint(n-1))
}
