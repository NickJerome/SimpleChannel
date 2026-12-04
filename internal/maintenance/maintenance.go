package maintenance

import (
	"context"
	"database/sql"
	"fmt"
	"log"
	"path/filepath"
	"time"

	_ "modernc.org/sqlite"
)

// MaintenanceManager handles database maintenance operations
type MaintenanceManager struct {
	dataDir    string
	shardCount int
}

// NewMaintenanceManager creates a new maintenance manager
func NewMaintenanceManager(dataDir string, shardCount int) *MaintenanceManager {
	return &MaintenanceManager{
		dataDir:    dataDir,
		shardCount: shardCount,
	}
}

// Start starts the maintenance scheduler
func (mm *MaintenanceManager) Start(ctx context.Context, intervalMin int) {
	ticker := time.NewTicker(time.Duration(intervalMin) * time.Minute)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			log.Printf("Starting scheduled maintenance...")
			if err := mm.MaintainAllShards(ctx); err != nil {
				log.Printf("Maintenance failed: %v", err)
			}
		}
	}
}

// MaintainAllShards performs maintenance on all shards
func (mm *MaintenanceManager) MaintainAllShards(ctx context.Context) error {
	for i := 0; i < mm.shardCount; i++ {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		dbPath := filepath.Join(mm.dataDir, fmt.Sprintf("shard-%d.db", i))

		if err := mm.maintainShard(dbPath); err != nil {
			log.Printf("Failed to maintain shard %d: %v", i, err)
			continue
		}

		log.Printf("Maintained shard %d", i)
	}

	return nil
}

// maintainShard performs maintenance on a single shard
func (mm *MaintenanceManager) maintainShard(dbPath string) error {
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer db.Close()

	// 1. WAL checkpoint - flush WAL to main database
	if err := mm.walCheckpoint(db); err != nil {
		log.Printf("WAL checkpoint failed: %v", err)
	}

	// 2. Integrity check
	if err := mm.integrityCheck(db); err != nil {
		return fmt.Errorf("integrity check: %w", err)
	}

	// 3. Incremental vacuum - reclaim free pages
	if err := mm.incrementalVacuum(db); err != nil {
		log.Printf("Incremental vacuum failed: %v", err)
	}

	// 4. Analyze - update query planner statistics
	if err := mm.analyze(db); err != nil {
		log.Printf("Analyze failed: %v", err)
	}

	return nil
}

// walCheckpoint performs a WAL checkpoint
func (mm *MaintenanceManager) walCheckpoint(db *sql.DB) error {
	_, err := db.Exec("PRAGMA wal_checkpoint(FULL)")
	return err
}

// integrityCheck performs an integrity check
func (mm *MaintenanceManager) integrityCheck(db *sql.DB) error {
	var result string
	err := db.QueryRow("PRAGMA integrity_check").Scan(&result)
	if err != nil {
		return err
	}

	if result != "ok" {
		return fmt.Errorf("integrity check failed: %s", result)
	}

	return nil
}

// incrementalVacuum performs an incremental vacuum to reclaim free pages
func (mm *MaintenanceManager) incrementalVacuum(db *sql.DB) error {
	// Set page count to reclaim (e.g., 100 pages)
	_, err := db.Exec("PRAGMA incremental_vacuum(100)")
	return err
}

// analyze updates query planner statistics
func (mm *MaintenanceManager) analyze(db *sql.DB) error {
	_, err := db.Exec("ANALYZE")
	return err
}

// RetentionManager handles message retention policies
type RetentionManager struct {
	dataDir    string
	shardCount int
	retentionDays int
}

// NewRetentionManager creates a new retention manager
func NewRetentionManager(dataDir string, shardCount int, retentionDays int) *RetentionManager {
	return &RetentionManager{
		dataDir:       dataDir,
		shardCount:    shardCount,
		retentionDays: retentionDays,
	}
}

// Start starts the retention scheduler
func (rm *RetentionManager) Start(ctx context.Context, intervalMin int) {
	ticker := time.NewTicker(time.Duration(intervalMin) * time.Minute)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			log.Printf("Starting scheduled retention cleanup...")
			if err := rm.CleanupAllShards(ctx); err != nil {
				log.Printf("Retention cleanup failed: %v", err)
			}
		}
	}
}

// CleanupAllShards removes old messages from all shards
func (rm *RetentionManager) CleanupAllShards(ctx context.Context) error {
	cutoffTime := time.Now().AddDate(0, 0, -rm.retentionDays).Unix()

	for i := 0; i < rm.shardCount; i++ {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		dbPath := filepath.Join(rm.dataDir, fmt.Sprintf("shard-%d.db", i))

		if err := rm.cleanupShard(dbPath, cutoffTime); err != nil {
			log.Printf("Failed to cleanup shard %d: %v", i, err)
			continue
		}

		log.Printf("Cleaned up shard %d", i)
	}

	return nil
}

// cleanupShard removes old messages from a single shard
func (rm *RetentionManager) cleanupShard(dbPath string, cutoffTime int64) error {
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer db.Close()

	// Delete messages older than cutoff
	result, err := db.Exec("DELETE FROM messages WHERE ts < ?", cutoffTime)
	if err != nil {
		return fmt.Errorf("delete old messages: %w", err)
	}

	deleted, err := result.RowsAffected()
	if err == nil && deleted > 0 {
		log.Printf("Deleted %d old messages", deleted)
	}

	return nil
}