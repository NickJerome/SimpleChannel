-- s3chan shard schema
-- Each shard is a separate SQLite file with this schema

-- Channels table: stores channels assigned to this shard
CREATE TABLE IF NOT EXISTS channels (
  id            INTEGER PRIMARY KEY,
  name          TEXT UNIQUE NOT NULL,
  topic         TEXT DEFAULT '',
  created_at    INTEGER NOT NULL,
  archived      INTEGER NOT NULL DEFAULT 0
);

-- Members table: channel membership
CREATE TABLE IF NOT EXISTS members (
  channel_id INTEGER NOT NULL,
  user_id    TEXT NOT NULL,
  role       INTEGER NOT NULL DEFAULT 0,   -- 0 member / 1 admin / 2 owner
  joined_at  INTEGER NOT NULL,
  PRIMARY KEY (channel_id, user_id)
);

CREATE INDEX IF NOT EXISTS idx_member_user ON members(user_id);

-- Messages table: stores encrypted messages
CREATE TABLE IF NOT EXISTS messages (
  id         INTEGER PRIMARY KEY AUTOINCREMENT,  -- per-shard monotonic id
  channel_id INTEGER NOT NULL,
  kind       INTEGER NOT NULL,      -- 0 app / 1 sender_key_distribution
  sender_id  TEXT NOT NULL,
  recipient_id TEXT,                -- kind=1: recipient user_id; kind=0: NULL (broadcast)
  ts         INTEGER NOT NULL,
  body       BLOB NOT NULL,         -- Sender Keys ciphertext (opaque)
  msg_uid    TEXT                   -- client idempotency key
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_msg_uid ON messages(msg_uid) WHERE msg_uid IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_msg_chan ON messages(channel_id, id);

-- Cursors table: per-user per-channel read cursor
CREATE TABLE IF NOT EXISTS cursors (
  user_id      TEXT NOT NULL,
  channel_id   INTEGER NOT NULL,
  last_msg_id  INTEGER NOT NULL DEFAULT 0,
  updated_at   INTEGER NOT NULL,
  PRIMARY KEY (user_id, channel_id)
);

-- Pragmas for each shard
PRAGMA journal_mode = WAL;
PRAGMA synchronous = NORMAL;
PRAGMA busy_timeout = 5000;
PRAGMA cache_size = -2048;  -- 2MB per shard
PRAGMA auto_vacuum = INCREMENTAL;
PRAGMA wal_autocheckpoint = 1000;