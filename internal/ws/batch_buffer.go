package ws

import (
	"sync"
	"time"
)

// BatchBuffer accumulates messages and flushes them in batches
type BatchBuffer struct {
	mu           sync.Mutex
	buffer       [][]byte // Buffered messages
	totalSize    int      // Total size in bytes
	maxMessages  int      // Max messages per batch
	maxBytes     int      // Max bytes per batch
	maxWaitMs    int      // Max wait time in milliseconds
	lastFlush    time.Time
	flushCh      chan struct{} // Signal to trigger flush
}

// NewBatchBuffer creates a new batch buffer
func NewBatchBuffer(maxMessages, maxBytes, maxWaitMs int) *BatchBuffer {
	return &BatchBuffer{
		buffer:      make([][]byte, 0),
		totalSize:   0,
		maxMessages: maxMessages,
		maxBytes:    maxBytes,
		maxWaitMs:   maxWaitMs,
		lastFlush:   time.Now(),
		flushCh:     make(chan struct{}, 1),
	}
}

// Add adds a message to the buffer
// Returns true if buffer should flush immediately
func (b *BatchBuffer) Add(msg []byte) bool {
	b.mu.Lock()
	defer b.mu.Unlock()

	b.buffer = append(b.buffer, msg)
	b.totalSize += len(msg)

	// Check if we should flush immediately
	shouldFlush := len(b.buffer) >= b.maxMessages || b.totalSize >= b.maxBytes

	if shouldFlush {
		// Signal flush (non-blocking)
		select {
		case b.flushCh <- struct{}{}:
		default:
		}
	}

	return shouldFlush
}

// Flush retrieves all buffered messages and resets the buffer
// Returns the messages and total size
func (b *BatchBuffer) Flush() ([][]byte, int) {
	b.mu.Lock()
	defer b.mu.Unlock()

	if len(b.buffer) == 0 {
		return nil, 0
	}

	msgs := b.buffer
	size := b.totalSize

	// Reset buffer
	b.buffer = make([][]byte, 0)
	b.totalSize = 0
	b.lastFlush = time.Now()

	return msgs, size
}

// ShouldFlushTime checks if the buffer has waited too long
func (b *BatchBuffer) ShouldFlushTime() bool {
	b.mu.Lock()
	defer b.mu.Unlock()

	if len(b.buffer) == 0 {
		return false
	}

	elapsed := time.Since(b.lastFlush)
	return elapsed > time.Duration(b.maxWaitMs)*time.Millisecond
}

// Len returns the number of buffered messages
func (b *BatchBuffer) Len() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.buffer)
}