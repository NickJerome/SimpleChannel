package config

// Config holds server configuration
type Config struct {
	// Server
	ListenAddr string // WebSocket listen address (e.g., ":8080")

	// Sharding
	ShardCount int    // Number of shards (default: 32)
	DataDir    string // Directory for shard SQLite files

	// Consul
	ConsulAddr string // Consul address (e.g., "localhost:8500")
	MachineID  string // This machine's identifier

	// Limits
	MaxConnections    int // Max concurrent connections (default: 8000)
	MaxMsgSize        int // Max message size in bytes (default: 60KB)
	RateLimitPerUser  int // Messages per second per user (default: 20)

	// Batching
	BatchMaxMessages int // Max messages per batch (default: 20)
	BatchMaxBytes    int // Max bytes per batch (default: 64KB)
	BatchMaxWaitMs   int // Max wait time in ms (default: 50)

	// Backup
	BackupIntervalMin int    // Backup interval in minutes (default: 15)
	BackupDir         string // Local backup directory
}

// DefaultConfig returns a config with sensible defaults
func DefaultConfig() *Config {
	return &Config{
		ListenAddr:        ":8080",
		ShardCount:        32,
		DataDir:           "./data",
		ConsulAddr:        "localhost:8500",
		MachineID:         "machine-1",
		MaxConnections:    8000,
		MaxMsgSize:        60 * 1024, // 60KB
		RateLimitPerUser:  20,
		BatchMaxMessages:  20,
		BatchMaxBytes:     64 * 1024, // 64KB
		BatchMaxWaitMs:    50,
		BackupIntervalMin: 15,
		BackupDir:         "./backup",
	}
}