package storage

import (
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"sync"

	_ "modernc.org/sqlite"
)

// Manager manages multiple shard databases
type Manager struct {
	mu       sync.RWMutex
	shards   map[int]*sql.DB
	shardCnt int
	dataDir  string
}

// NewManager creates a new shard manager
func NewManager(dataDir string, shardCount int) (*Manager, error) {
	if err := os.MkdirAll(dataDir, 0755); err != nil {
		return nil, fmt.Errorf("create data dir: %w", err)
	}

	m := &Manager{
		shards:   make(map[int]*sql.DB),
		shardCnt: shardCount,
		dataDir:  dataDir,
	}

	return m, nil
}

// OpenShard opens (or creates) a shard database
func (m *Manager) OpenShard(shardID int) (*sql.DB, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if db, ok := m.shards[shardID]; ok {
		return db, nil
	}

	if shardID < 0 || shardID >= m.shardCnt {
		return nil, fmt.Errorf("invalid shard id: %d", shardID)
	}

	dbPath := filepath.Join(m.dataDir, fmt.Sprintf("shard-%02d.db", shardID))
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		return nil, fmt.Errorf("open shard %d: %w", shardID, err)
	}

	// Apply pragmas
	pragmas := []string{
		"PRAGMA journal_mode = WAL",
		"PRAGMA synchronous = NORMAL",
		"PRAGMA busy_timeout = 5000",
		"PRAGMA cache_size = -2048",
		"PRAGMA auto_vacuum = INCREMENTAL",
		"PRAGMA wal_autocheckpoint = 1000",
	}
	for _, pragma := range pragmas {
		if _, err := db.Exec(pragma); err != nil {
			db.Close()
			return nil, fmt.Errorf("apply pragma: %w", err)
		}
	}

	// Apply schema
	schema := `
	CREATE TABLE IF NOT EXISTS channels (
		id            INTEGER PRIMARY KEY,
		name          TEXT UNIQUE NOT NULL,
		topic         TEXT DEFAULT '',
		created_at    INTEGER NOT NULL,
		archived      INTEGER NOT NULL DEFAULT 0
	);

	CREATE TABLE IF NOT EXISTS members (
		channel_id INTEGER NOT NULL,
		user_id    TEXT NOT NULL,
		role       INTEGER NOT NULL DEFAULT 0,
		joined_at  INTEGER NOT NULL,
		PRIMARY KEY (channel_id, user_id)
	);

	CREATE INDEX IF NOT EXISTS idx_member_user ON members(user_id);

	CREATE TABLE IF NOT EXISTS messages (
		id         INTEGER PRIMARY KEY AUTOINCREMENT,
		channel_id INTEGER NOT NULL,
		kind       INTEGER NOT NULL,
		sender_id  TEXT NOT NULL,
		recipient_id TEXT,
		ts         INTEGER NOT NULL,
		body       BLOB NOT NULL,
		msg_uid    TEXT
	);

	CREATE UNIQUE INDEX IF NOT EXISTS idx_msg_uid ON messages(msg_uid) WHERE msg_uid IS NOT NULL;
	CREATE INDEX IF NOT EXISTS idx_msg_chan ON messages(channel_id, id);

	CREATE TABLE IF NOT EXISTS cursors (
		user_id      TEXT NOT NULL,
		channel_id   INTEGER NOT NULL,
		last_msg_id  INTEGER NOT NULL DEFAULT 0,
		updated_at   INTEGER NOT NULL,
		PRIMARY KEY (user_id, channel_id)
	);
	`

	if _, err := db.Exec(schema); err != nil {
		db.Close()
		return nil, fmt.Errorf("apply schema: %w", err)
	}

	m.shards[shardID] = db
	return db, nil
}

// GetShard returns an already-opened shard database
func (m *Manager) GetShard(shardID int) (*sql.DB, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	db, ok := m.shards[shardID]
	if !ok {
		return nil, fmt.Errorf("shard %d not opened", shardID)
	}
	return db, nil
}

// CloseShard closes a shard database
func (m *Manager) CloseShard(shardID int) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	db, ok := m.shards[shardID]
	if !ok {
		return nil
	}

	delete(m.shards, shardID)
	return db.Close()
}

// CloseAll closes all shard databases
func (m *Manager) CloseAll() error {
	m.mu.Lock()
	defer m.mu.Unlock()

	var lastErr error
	for id, db := range m.shards {
		if err := db.Close(); err != nil {
			lastErr = err
		}
		delete(m.shards, id)
	}
	return lastErr
}

// ShardForChannel returns the shard ID for a given channel ID
func ShardForChannel(channelID int, shardCount int) int {
	// Simple hash: channelID % shardCount
	// In production, you might use a better hash function
	return channelID % shardCount
}