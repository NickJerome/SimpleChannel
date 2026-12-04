package writer

import (
	"context"
	"database/sql"
	"log"
	"sync"
	"time"
)

// Message represents a message to be persisted
type Message struct {
	ChannelID   string
	SenderID    string
	RecipientID string // Empty for broadcast (kind=0)
	Kind        int    // 0=app, 1=key_distribution
	Body        []byte
	MsgUID      string
	Timestamp   int64
	AckCh       chan int64 // Channel to send ack (message ID) after commit
}

// BatchWriter manages batch writing for a single shard
type BatchWriter struct {
	mu          sync.Mutex
	db          *sql.DB
	shardID     int
	queue       []*Message
	batchSize   int
	maxWait     time.Duration
	lastFlush   time.Time
	ctx         context.Context
	cancel      context.CancelFunc
	wg          sync.WaitGroup
}

// NewBatchWriter creates a new batch writer for a shard
func NewBatchWriter(db *sql.DB, shardID int, batchSize int, maxWait time.Duration) *BatchWriter {
	ctx, cancel := context.WithCancel(context.Background())
	w := &BatchWriter{
		db:        db,
		shardID:   shardID,
		queue:     make([]*Message, 0),
		batchSize: batchSize,
		maxWait:   maxWait,
		lastFlush: time.Now(),
		ctx:       ctx,
		cancel:    cancel,
	}
	return w
}

// Start starts the batch writer goroutine
func (w *BatchWriter) Start() {
	w.wg.Add(1)
	go w.run()
}

// Stop stops the batch writer
func (w *BatchWriter) Stop() {
	w.cancel()
	w.wg.Wait()
}

// Enqueue adds a message to the queue
func (w *BatchWriter) Enqueue(msg *Message) {
	w.mu.Lock()
	defer w.mu.Unlock()

	w.queue = append(w.queue, msg)

	// Check if we should flush immediately
	if len(w.queue) >= w.batchSize {
		w.flush()
	}
}

// run is the main batch writer loop
func (w *BatchWriter) run() {
	defer w.wg.Done()

	ticker := time.NewTicker(w.maxWait)
	defer ticker.Stop()

	for {
		select {
		case <-w.ctx.Done():
			// Flush remaining messages before exit
			w.mu.Lock()
			if len(w.queue) > 0 {
				w.flush()
			}
			w.mu.Unlock()
			return

		case <-ticker.C:
			// Time to flush
			w.mu.Lock()
			if len(w.queue) > 0 {
				w.flush()
			}
			w.mu.Unlock()
		}
	}
}

// flush commits the current batch to SQLite
func (w *BatchWriter) flush() {
	if len(w.queue) == 0 {
		return
	}

	// Take all messages from queue
	batch := w.queue
	w.queue = make([]*Message, 0)
	w.lastFlush = time.Now()

	// Begin transaction
	tx, err := w.db.Begin()
	if err != nil {
		log.Printf("Shard %d: begin transaction failed: %v", w.shardID, err)
		// Send error to all ack channels
		for _, msg := range batch {
			if msg.AckCh != nil {
				msg.AckCh <- -1 // Error indicator
			}
		}
		return
	}

	// Insert all messages
	stmt, err := tx.Prepare(
		`INSERT INTO messages (channel_id, kind, sender_id, recipient_id, ts, body, msg_uid)
		 VALUES (?, ?, ?, ?, ?, ?, ?)`,
	)
	if err != nil {
		log.Printf("Shard %d: prepare statement failed: %v", w.shardID, err)
		tx.Rollback()
		for _, msg := range batch {
			if msg.AckCh != nil {
				msg.AckCh <- -1
			}
		}
		return
	}
	defer stmt.Close()

	// Insert each message and collect IDs
	for _, msg := range batch {
		result, err := stmt.Exec(
			msg.ChannelID,
			msg.Kind,
			msg.SenderID,
			msg.RecipientID,
			msg.Timestamp,
			msg.Body,
			msg.MsgUID,
		)
		if err != nil {
			log.Printf("Shard %d: insert message failed: %v", w.shardID, err)
			continue // Skip this message, continue with others
		}

		msgID, err := result.LastInsertId()
		if err != nil {
			log.Printf("Shard %d: get last insert ID failed: %v", w.shardID, err)
			continue
		}

		// Send ack
		if msg.AckCh != nil {
			select {
			case msg.AckCh <- msgID:
			case <-time.After(100 * time.Millisecond):
				log.Printf("Shard %d: ack send timeout", w.shardID)
			}
		}
	}

	// Commit transaction
	if err := tx.Commit(); err != nil {
		log.Printf("Shard %d: commit failed: %v", w.shardID, err)
		tx.Rollback()
		return
	}

	log.Printf("Shard %d: committed batch of %d messages", w.shardID, len(batch))
}

// Manager manages batch writers for all shards
type Manager struct {
	writers   map[int]*BatchWriter
	batchSize int
	maxWait   time.Duration
}

// NewManager creates a new writer manager
func NewManager(batchSize int, maxWait time.Duration) *Manager {
	return &Manager{
		writers:   make(map[int]*BatchWriter),
		batchSize: batchSize,
		maxWait:   maxWait,
	}
}

// AddShard adds a batch writer for a shard
func (m *Manager) AddShard(shardID int, db *sql.DB) {
	writer := NewBatchWriter(db, shardID, m.batchSize, m.maxWait)
	m.writers[shardID] = writer
	writer.Start()
}

// GetWriter returns the batch writer for a shard
func (m *Manager) GetWriter(shardID int) *BatchWriter {
	return m.writers[shardID]
}

// StopAll stops all batch writers
func (m *Manager) StopAll() {
	for _, writer := range m.writers {
		writer.Stop()
	}
}