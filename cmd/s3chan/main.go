package main

import (
	"context"
	"log"
	"net"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"s3chan/internal/backup"
	"s3chan/internal/config"
	"s3chan/internal/consul"
	"s3chan/internal/maintenance"
	"s3chan/internal/storage"
	"s3chan/internal/writer"
	"s3chan/internal/ws"
)

func main() {
	// Load configuration (for now, use defaults)
	cfg := config.DefaultConfig()

	log.Printf("s3chan server starting...")
	log.Printf("Listen address: %s", cfg.ListenAddr)
	log.Printf("Shard count: %d", cfg.ShardCount)
	log.Printf("Data directory: %s", cfg.DataDir)

	// Initialize Consul client (if configured)
	var consulClient *consul.Client
	if cfg.ConsulAddr != "" {
		consulConfig := &consul.Config{
			Address:     cfg.ConsulAddr,
			ServiceName: "s3chan",
			ServiceID:   cfg.MachineID,
			TTL:         30 * time.Second,
		}

		var err error
		consulClient, err = consul.NewClient(consulConfig)
		if err != nil {
			log.Fatalf("Failed to create Consul client: %v", err)
		}
		log.Printf("Consul client initialized (address=%s)", cfg.ConsulAddr)
	}

	// Initialize storage manager
	storageMgr, err := storage.NewManager(cfg.DataDir, cfg.ShardCount)
	if err != nil {
		log.Fatalf("Failed to create storage manager: %v", err)
	}

	// Open all shards
	for i := 0; i < cfg.ShardCount; i++ {
		_, err := storageMgr.OpenShard(i)
		if err != nil {
			log.Fatalf("Failed to open shard %d: %v", i, err)
		}
		log.Printf("Opened shard %d", i)
	}

	log.Printf("All %d shards opened successfully", cfg.ShardCount)

	// Register service and shard mappings in Consul (if configured)
	if consulClient != nil {
		// Extract host and port from listen address
		host, portStr, err := net.SplitHostPort(cfg.ListenAddr)
		if err != nil {
			log.Fatalf("Failed to parse listen address: %v", err)
		}

		// Parse port
		port, err := strconv.Atoi(portStr)
		if err != nil {
			log.Fatalf("Failed to parse port: %v", err)
		}

		// Register service
		err = consulClient.RegisterService(cfg.MachineID, host, port)
		if err != nil {
			log.Printf("Warning: Failed to register service in Consul: %v", err)
		} else {
			log.Printf("Service registered in Consul")
		}

		// Register all shard mappings
		for i := 0; i < cfg.ShardCount; i++ {
			mapping := &consul.ShardMapping{
				ShardID:  i,
				NodeID:   cfg.MachineID,
				Address:  host,
				Port:     port,
				LastSeen: time.Now().Unix(),
			}
			err = consulClient.RegisterShard(mapping)
			if err != nil {
				log.Printf("Warning: Failed to register shard %d in Consul: %v", i, err)
			}
		}
		log.Printf("All %d shard mappings registered in Consul", cfg.ShardCount)
	}

	// Create writer manager for batch writing
	writerMgr := writer.NewManager(cfg.BatchMaxMessages, time.Duration(cfg.BatchMaxWaitMs)*time.Millisecond)

	// Add batch writers for each shard
	for i := 0; i < cfg.ShardCount; i++ {
		db, err := storageMgr.GetShard(i)
		if err != nil {
			log.Fatalf("Failed to get shard %d for writer: %v", i, err)
		}
		writerMgr.AddShard(i, db)
		log.Printf("Added batch writer for shard %d", i)
	}

	log.Printf("All batch writers started")

	// Create backup manager
	backupMgr := backup.NewBackupManager(cfg.DataDir, cfg.BackupDir, cfg.ShardCount, cfg.BackupIntervalMin)

	// Create maintenance manager
	maintMgr := maintenance.NewMaintenanceManager(cfg.DataDir, cfg.ShardCount)

	// Create retention manager (30 days retention)
	retentionMgr := maintenance.NewRetentionManager(cfg.DataDir, cfg.ShardCount, 30)

	// Create Hub with storage manager and writer manager
	hub := ws.NewHub(storageMgr, writerMgr, cfg.ShardCount)

	// Create WebSocket server
	wsServer := ws.NewServer(cfg, hub)

	// Create context for graceful shutdown
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Start backup scheduler
	go backupMgr.Start(ctx)
	log.Printf("Backup scheduler started (interval=%d min)", cfg.BackupIntervalMin)

	// Start maintenance scheduler (every 60 minutes)
	go maintMgr.Start(ctx, 60)
	log.Printf("Maintenance scheduler started (interval=60 min)")

	// Start retention scheduler (every 24 hours)
	go retentionMgr.Start(ctx, 1440)
	log.Printf("Retention scheduler started (interval=24 hours, retention=30 days)")

	// Start Consul heartbeat (if configured)
	if consulClient != nil {
		go func() {
			ticker := time.NewTicker(10 * time.Second) // Renew TTL every 10s (TTL is 30s)
			defer ticker.Stop()

			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					err := consulClient.UpdateTTL()
					if err != nil {
						log.Printf("Warning: Failed to update Consul TTL: %v", err)
					}
				}
			}
		}()
		log.Printf("Consul heartbeat started (TTL=30s, renew=10s)")
	}

	// Handle interrupt signal
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	go func() {
		<-sigCh
		log.Printf("Shutting down...")
		cancel()
	}()

	// Start WebSocket server (blocks until context is done)
	if err := wsServer.Start(ctx); err != nil {
		log.Printf("WebSocket server error: %v", err)
	}

	// Stop all batch writers
	log.Printf("Stopping batch writers...")
	writerMgr.StopAll()

	// Deregister from Consul (if configured)
	if consulClient != nil {
		log.Printf("Deregistering from Consul...")
		err = consulClient.DeregisterService()
		if err != nil {
			log.Printf("Warning: Failed to deregister from Consul: %v", err)
		}
	}

	// Close all shards
	if err := storageMgr.CloseAll(); err != nil {
		log.Printf("Error closing shards: %v", err)
	}

	log.Printf("Server stopped.")
}