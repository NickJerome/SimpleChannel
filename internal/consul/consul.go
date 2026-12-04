package consul

import (
	"fmt"
	"log"
	"time"

	"github.com/hashicorp/consul/api"
)

// Client wraps Consul API client
type Client struct {
	client *api.Client
	config *Config
}

// Config holds Consul configuration
type Config struct {
	Address    string        // Consul address (e.g., "localhost:8500")
	ServiceName string       // Service name for registration
	ServiceID  string        // Unique service ID
	TTL        time.Duration // Lease TTL
}

// ShardMapping represents a shard's location
type ShardMapping struct {
	ShardID  int    // Shard ID (0-31)
	NodeID   string // Node identifier (machine ID)
	Address  string // Machine address
	Port     int    // WebSocket port
	LastSeen int64  // Last heartbeat timestamp
}

// NewClient creates a new Consul client
func NewClient(config *Config) (*Client, error) {
	consulConfig := api.DefaultConfig()
	consulConfig.Address = config.Address

	client, err := api.NewClient(consulConfig)
	if err != nil {
		return nil, fmt.Errorf("create consul client: %w", err)
	}

	return &Client{
		client: client,
		config: config,
	}, nil
}

// RegisterService registers this node in Consul
func (c *Client) RegisterService(nodeID string, address string, port int) error {
	registration := &api.AgentServiceRegistration{
		ID:      fmt.Sprintf("%s-%s", c.config.ServiceName, nodeID),
		Name:    c.config.ServiceName,
		Tags:    []string{"s3chan", "server"},
		Address: address,
		Port:    port,
		Check: &api.AgentServiceCheck{
			TTL:                             c.config.TTL.String(),
			DeregisterCriticalServiceAfter: "1m",
		},
	}

	if err := c.client.Agent().ServiceRegister(registration); err != nil {
		return fmt.Errorf("register service: %w", err)
	}

	log.Printf("Consul: registered service %s (node=%s, addr=%s:%d)", c.config.ServiceName, nodeID, address, port)
	return nil
}

// UpdateTTL updates the service TTL (heartbeat)
func (c *Client) UpdateTTL() error {
	serviceID := fmt.Sprintf("%s-%s", c.config.ServiceName, c.config.ServiceID)
	if err := c.client.Agent().PassTTL(serviceID, ""); err != nil {
		return fmt.Errorf("update TTL: %w", err)
	}
	return nil
}

// DeregisterService removes this node from Consul
func (c *Client) DeregisterService() error {
	serviceID := fmt.Sprintf("%s-%s", c.config.ServiceName, c.config.ServiceID)
	if err := c.client.Agent().ServiceDeregister(serviceID); err != nil {
		return fmt.Errorf("deregister service: %w", err)
	}
	log.Printf("Consul: deregistered service %s", serviceID)
	return nil
}

// RegisterShard registers a shard mapping in Consul KV
func (c *Client) RegisterShard(mapping *ShardMapping) error {
	key := fmt.Sprintf("s3chan/shards/%d", mapping.ShardID)
	value := fmt.Sprintf("%s:%s:%d:%d", mapping.NodeID, mapping.Address, mapping.Port, mapping.LastSeen)

	kv := c.client.KV()
	p := &api.KVPair{Key: key, Value: []byte(value)}

	if _, err := kv.Put(p, nil); err != nil {
		return fmt.Errorf("register shard %d: %w", mapping.ShardID, err)
	}

	log.Printf("Consul: registered shard %d -> %s:%d", mapping.ShardID, mapping.Address, mapping.Port)
	return nil
}

// GetShardMapping retrieves a shard mapping from Consul KV
func (c *Client) GetShardMapping(shardID int) (*ShardMapping, error) {
	key := fmt.Sprintf("s3chan/shards/%d", shardID)

	kv := c.client.KV()
	pair, _, err := kv.Get(key, nil)
	if err != nil {
		return nil, fmt.Errorf("get shard %d: %w", shardID, err)
	}

	if pair == nil {
		return nil, fmt.Errorf("shard %d not found", shardID)
	}

	// Parse value: nodeID:address:port:lastSeen
	var nodeID, address string
	var port int
	var lastSeen int64
	_, err = fmt.Sscanf(string(pair.Value), "%s:%s:%d:%d", &nodeID, &address, &port, &lastSeen)
	if err != nil {
		return nil, fmt.Errorf("parse shard mapping: %w", err)
	}

	return &ShardMapping{
		ShardID:  shardID,
		NodeID:   nodeID,
		Address:  address,
		Port:     port,
		LastSeen: lastSeen,
	}, nil
}

// GetAllShardMappings retrieves all shard mappings from Consul KV
func (c *Client) GetAllShardMappings() (map[int]*ShardMapping, error) {
	kv := c.client.KV()
	pairs, _, err := kv.List("s3chan/shards/", nil)
	if err != nil {
		return nil, fmt.Errorf("list shards: %w", err)
	}

	mappings := make(map[int]*ShardMapping)
	for _, pair := range pairs {
		// Extract shard ID from key: s3chan/shards/{shardID}
		var shardID int
		_, err := fmt.Sscanf(pair.Key, "s3chan/shards/%d", &shardID)
		if err != nil {
			log.Printf("Consul: invalid shard key %s: %v", pair.Key, err)
			continue
		}

		// Parse value: nodeID:address:port:lastSeen
		var nodeID, address string
		var port int
		var lastSeen int64
		_, err = fmt.Sscanf(string(pair.Value), "%s:%s:%d:%d", &nodeID, &address, &port, &lastSeen)
		if err != nil {
			log.Printf("Consul: invalid shard value %s: %v", pair.Key, err)
			continue
		}

		mappings[shardID] = &ShardMapping{
			ShardID:  shardID,
			NodeID:   nodeID,
			Address:  address,
			Port:     port,
			LastSeen: lastSeen,
		}
	}

	return mappings, nil
}

// WatchShardMappings watches for shard mapping changes
func (c *Client) WatchShardMappings(ch chan<- map[int]*ShardMapping) {
	kv := c.client.KV()
	options := api.QueryOptions{WaitTime: 30 * time.Second}

	for {
		pairs, meta, err := kv.List("s3chan/shards/", &options)
		if err != nil {
			log.Printf("Consul: watch error: %v", err)
			time.Sleep(5 * time.Second)
			continue
		}

		mappings := make(map[int]*ShardMapping)
		for _, pair := range pairs {
			var shardID int
			_, err := fmt.Sscanf(pair.Key, "s3chan/shards/%d", &shardID)
			if err != nil {
				continue
			}

			var nodeID, address string
			var port int
			var lastSeen int64
			_, err = fmt.Sscanf(string(pair.Value), "%s:%s:%d:%d", &nodeID, &address, &port, &lastSeen)
			if err != nil {
				continue
			}

			mappings[shardID] = &ShardMapping{
				ShardID:  shardID,
				NodeID:   nodeID,
				Address:  address,
				Port:     port,
				LastSeen: lastSeen,
			}
		}

		// Send mappings to channel
		select {
		case ch <- mappings:
		default:
		}

		// Update wait index for next watch
		options.WaitIndex = meta.LastIndex
	}
}