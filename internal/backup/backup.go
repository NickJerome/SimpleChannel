package backup

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"time"

	_ "modernc.org/sqlite"
)

// BackupManager handles SQLite online backups
type BackupManager struct {
	dataDir      string
	backupDir    string
	shardCount   int
	backupInterval time.Duration
}

// NewBackupManager creates a new backup manager
func NewBackupManager(dataDir, backupDir string, shardCount int, intervalMin int) *BackupManager {
	return &BackupManager{
		dataDir:        dataDir,
		backupDir:      backupDir,
		shardCount:     shardCount,
		backupInterval: time.Duration(intervalMin) * time.Minute,
	}
}

// Start starts the backup scheduler
func (bm *BackupManager) Start(ctx context.Context) {
	ticker := time.NewTicker(bm.backupInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			log.Printf("Starting scheduled backup...")
			if err := bm.BackupAllShards(ctx); err != nil {
				log.Printf("Backup failed: %v", err)
			}
		}
	}
}

// BackupAllShards backs up all shards
func (bm *BackupManager) BackupAllShards(ctx context.Context) error {
	timestamp := time.Now().Format("20060102-150405")
	backupPath := filepath.Join(bm.backupDir, timestamp)

	if err := os.MkdirAll(backupPath, 0755); err != nil {
		return fmt.Errorf("create backup directory: %w", err)
	}

	for i := 0; i < bm.shardCount; i++ {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		dbPath := filepath.Join(bm.dataDir, fmt.Sprintf("shard-%d.db", i))
		backupFile := filepath.Join(backupPath, fmt.Sprintf("shard-%d.db", i))

		if err := bm.backupShard(dbPath, backupFile); err != nil {
			log.Printf("Failed to backup shard %d: %v", i, err)
			continue
		}

		log.Printf("Backed up shard %d", i)
	}

	// Create manifest
	if err := bm.createManifest(backupPath, timestamp); err != nil {
		log.Printf("Failed to create manifest: %v", err)
	}

	log.Printf("Backup completed: %s", backupPath)
	return nil
}

// backupShard performs an online backup of a single shard
func (bm *BackupManager) backupShard(srcPath, dstPath string) error {
	// Open source database
	srcDB, err := sql.Open("sqlite", srcPath)
	if err != nil {
		return fmt.Errorf("open source database: %w", err)
	}
	defer srcDB.Close()

	// Use SQLite backup API via VACUUM INTO
	// This is an online backup that doesn't block writes
	_, err = srcDB.Exec("VACUUM INTO ?", dstPath)
	if err != nil {
		return fmt.Errorf("vacuum into: %w", err)
	}

	// Verify backup integrity
	if err := bm.verifyBackup(dstPath); err != nil {
		os.Remove(dstPath)
		return fmt.Errorf("verify backup: %w", err)
	}

	// Compute checksum
	checksum, err := computeFileChecksum(dstPath)
	if err != nil {
		return fmt.Errorf("compute checksum: %w", err)
	}

	// Write checksum file
	checksumPath := dstPath + ".sha256"
	if err := os.WriteFile(checksumPath, []byte(checksum), 0644); err != nil {
		return fmt.Errorf("write checksum: %w", err)
	}

	return nil
}

// verifyBackup verifies backup integrity using PRAGMA integrity_check
func (bm *BackupManager) verifyBackup(dbPath string) error {
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		return err
	}
	defer db.Close()

	var result string
	err = db.QueryRow("PRAGMA integrity_check").Scan(&result)
	if err != nil {
		return err
	}

	if result != "ok" {
		return fmt.Errorf("integrity check failed: %s", result)
	}

	return nil
}

// computeFileChecksum computes SHA256 checksum of a file
func computeFileChecksum(filePath string) (string, error) {
	file, err := os.Open(filePath)
	if err != nil {
		return "", err
	}
	defer file.Close()

	hasher := sha256.New()
	if _, err := io.Copy(hasher, file); err != nil {
		return "", err
	}

	return hex.EncodeToString(hasher.Sum(nil)), nil
}

// createManifest creates a manifest file for the backup
func (bm *BackupManager) createManifest(backupPath, timestamp string) error {
	manifestPath := filepath.Join(backupPath, "manifest.json")

	manifest := fmt.Sprintf(`{
  "timestamp": "%s",
  "shard_count": %d,
  "backup_type": "online",
  "created_at": "%s"
}
`, timestamp, bm.shardCount, time.Now().Format(time.RFC3339))

	return os.WriteFile(manifestPath, []byte(manifest), 0644)
}