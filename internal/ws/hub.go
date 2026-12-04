package ws

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"log"
	"sync"
	"time"

	"s3chan/internal/storage"
	"s3chan/internal/writer"
)

// Hub manages connections and message routing
type Hub struct {
	mu            sync.RWMutex
	connections   map[string]*Connection       // user_id -> connection
	subscriptions map[string]map[string]bool   // channel_id -> set of user_ids
	storage       *storage.Manager             // storage manager
	writerMgr     *writer.Manager              // batch writer manager
	shardCount    int                          // number of shards
}

// NewHub creates a new Hub
func NewHub(storageMgr *storage.Manager, writerMgr *writer.Manager, shardCount int) *Hub {
	return &Hub{
		connections:   make(map[string]*Connection),
		subscriptions: make(map[string]map[string]bool),
		storage:       storageMgr,
		writerMgr:     writerMgr,
		shardCount:    shardCount,
	}
}

// RegisterConnection registers a new connection
func (h *Hub) RegisterConnection(userID string, conn *Connection) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.connections[userID] = conn
}

// UnregisterConnection unregisters a connection
func (h *Hub) UnregisterConnection(userID string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	delete(h.connections, userID)

	// Remove from all subscriptions
	for channelID := range h.subscriptions {
		delete(h.subscriptions[channelID], userID)
	}
}

// Subscribe subscribes a user to a channel
func (h *Hub) Subscribe(userID, channelID string) {
	h.mu.Lock()
	defer h.mu.Unlock()

	if h.subscriptions[channelID] == nil {
		h.subscriptions[channelID] = make(map[string]bool)
	}
	h.subscriptions[channelID][userID] = true

	log.Printf("User %s subscribed to channel %s", userID, channelID)
}

// Unsubscribe unsubscribes a user from a channel
func (h *Hub) Unsubscribe(userID, channelID string) {
	h.mu.Lock()
	defer h.mu.Unlock()

	if subs, ok := h.subscriptions[channelID]; ok {
		delete(subs, userID)
		if len(subs) == 0 {
			delete(h.subscriptions, channelID)
		}
	}

	log.Printf("User %s unsubscribed from channel %s", userID, channelID)
}

// FanoutMessage sends a message to all subscribed users in a channel
func (h *Hub) FanoutMessage(channelID string, msg Message) {
	h.mu.RLock()
	subscribers := h.subscriptions[channelID]
	h.mu.RUnlock()

	if subscribers == nil {
		return
	}

	// TODO: Implement batch fanout strategy here
	// For now, send immediately to each subscriber
	for userID := range subscribers {
		h.mu.RLock()
		conn, ok := h.connections[userID]
		h.mu.RUnlock()

		if ok {
			if err := conn.Send(msg); err != nil {
				log.Printf("Failed to send to user %s: %v", userID, err)
				// TODO: Handle send failure (mark for resync, etc.)
			}
		}
	}
}

// SaveMessage saves a message to the appropriate shard using batch writer
func (h *Hub) SaveMessage(channelID string, senderID string, recipientID string, kind int, body []byte, msgUID string) (int64, error) {
	// Calculate shard for this channel
	shardID := storage.ShardForChannel(hashChannelID(channelID), h.shardCount)

	// Get batch writer for this shard
	batchWriter := h.writerMgr.GetWriter(shardID)
	if batchWriter == nil {
		return 0, fmt.Errorf("no batch writer for shard %d", shardID)
	}

	// Create ack channel
	ackCh := make(chan int64, 1)

	// Enqueue message to batch writer
	msg := &writer.Message{
		ChannelID:   channelID,
		SenderID:    senderID,
		RecipientID: recipientID,
		Kind:        kind,
		Body:        body,
		MsgUID:      msgUID,
		Timestamp:   time.Now().Unix(),
		AckCh:       ackCh,
	}
	batchWriter.Enqueue(msg)

	// Wait for ack (message ID) from batch writer
	select {
	case msgID := <-ackCh:
		if msgID < 0 {
			return 0, fmt.Errorf("batch write failed for shard %d", shardID)
		}
		return msgID, nil
	case <-time.After(5 * time.Second):
		return 0, fmt.Errorf("timeout waiting for batch commit")
	}
}

// GetHistory retrieves message history from a shard
func (h *Hub) GetHistory(channelID string, beforeID int64, limit int) ([]Message, error) {
	// Calculate shard for this channel
	shardID := storage.ShardForChannel(hashChannelID(channelID), h.shardCount)

	// Get shard database
	db, err := h.storage.GetShard(shardID)
	if err != nil {
		return nil, err
	}

	// Query messages
	rows, err := db.Query(
		`SELECT id, channel_id, kind, sender_id, recipient_id, ts, body, msg_uid
		 FROM messages
		 WHERE channel_id = ? AND id < ?
		 ORDER BY id DESC
		 LIMIT ?`,
		channelID, beforeID, limit,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var messages []Message
	for rows.Next() {
		var msg Message
		var body []byte
		var recipientID sql.NullString

		err := rows.Scan(&msg.ID, &msg.Channel, &msg.Kind, &msg.Sender, &recipientID, &msg.Timestamp, &body, &msg.MsgUID)
		if err != nil {
			return nil, err
		}

		msg.Body = body
		if recipientID.Valid {
			msg.RecipientID = recipientID.String
		}

		messages = append(messages, msg)
	}

	return messages, nil
}

// GetMessagesAfter retrieves messages after a certain ID (for sync/catch-up)
func (h *Hub) GetMessagesAfter(channelID string, afterID int64, limit int) ([]Message, error) {
	// Calculate shard for this channel
	shardID := storage.ShardForChannel(hashChannelID(channelID), h.shardCount)

	// Get shard database
	db, err := h.storage.GetShard(shardID)
	if err != nil {
		return nil, err
	}

	// Query messages
	rows, err := db.Query(
		`SELECT id, channel_id, kind, sender_id, recipient_id, ts, body, msg_uid
		 FROM messages
		 WHERE channel_id = ? AND id > ?
		 ORDER BY id ASC
		 LIMIT ?`,
		channelID, afterID, limit,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var messages []Message
	for rows.Next() {
		var msg Message
		var body []byte
		var recipientID sql.NullString

		err := rows.Scan(&msg.ID, &msg.Channel, &msg.Kind, &msg.Sender, &recipientID, &msg.Timestamp, &body, &msg.MsgUID)
		if err != nil {
			return nil, err
		}

		msg.Body = body
		if recipientID.Valid {
			msg.RecipientID = recipientID.String
		}

		messages = append(messages, msg)
	}

	return messages, nil
}

// hashChannelID converts a channel ID string to an integer for shard routing
func hashChannelID(channelID string) int {
	// Simple hash function
	// In production, you might use a better hash (e.g., FNV, xxhash)
	hash := 0
	for _, c := range channelID {
		hash = hash*31 + int(c)
	}
	if hash < 0 {
		hash = -hash
	}
	return hash
}

// handleMessage handles an incoming message from a connection
func (s *Server) handleMessage(conn *Connection, msg *Message) {
	switch msg.Type {
	case "msg":
		s.handleSendMessage(conn, msg)
	case "history":
		s.handleHistoryRequest(conn, msg)
	case "sync":
		s.handleSyncRequest(conn, msg)
	case "ping":
		s.handlePing(conn)
	case "subscribe":
		s.handleSubscribe(conn, msg)
	case "unsubscribe":
		s.handleUnsubscribe(conn, msg)
	default:
		log.Printf("Unknown message type: %s", msg.Type)
	}
}

// handleSendMessage handles a send message request
func (s *Server) handleSendMessage(conn *Connection, msg *Message) {
	// Save message to storage
	msgID, err := s.hub.SaveMessage(
		msg.Channel,
		conn.userID,
		msg.RecipientID,
		msg.Kind,
		msg.Body,
		msg.MsgUID,
	)
	if err != nil {
		log.Printf("Failed to save message: %v", err)
		// TODO: Send error response to client
		return
	}

	// Send ack to sender
	ackMsg := Message{
		Type:   "ack",
		MsgUID: msg.MsgUID,
		ID:     msgID,
	}
	conn.Send(ackMsg)

	// Fanout to subscribers (if kind=0, broadcast)
	if msg.Kind == 0 {
		fanoutMsg := Message{
			Type:      "msg",
			Channel:   msg.Channel,
			ID:        msgID,
			Sender:    conn.userID,
			Timestamp: time.Now().Unix(),
			Body:      msg.Body,
			Kind:      msg.Kind,
		}
		s.hub.FanoutMessage(msg.Channel, fanoutMsg)
	}

	log.Printf("User %s sent message to channel %s (id=%d)", conn.userID, msg.Channel, msgID)
}

// handleHistoryRequest handles a history request
func (s *Server) handleHistoryRequest(conn *Connection, msg *Message) {
	// Query storage for history
	messages, err := s.hub.GetHistory(msg.Channel, msg.ID, msg.Limit)
	if err != nil {
		log.Printf("Failed to get history: %v", err)
		// Send empty response
		response := Message{
			Type:    "history",
			Channel: msg.Channel,
			Body:    []byte("[]"),
		}
		conn.Send(response)
		return
	}

	// Serialize messages to JSON
	bodyJSON, err := json.Marshal(messages)
	if err != nil {
		log.Printf("Failed to marshal history: %v", err)
		bodyJSON = []byte("[]")
	}

	// Send response
	response := Message{
		Type:    "history",
		Channel: msg.Channel,
		Body:    bodyJSON,
	}
	conn.Send(response)

	log.Printf("User %s requested history for channel %s (%d messages)", conn.userID, msg.Channel, len(messages))
}

// handleSyncRequest handles a sync request (catch-up after reconnect)
func (s *Server) handleSyncRequest(conn *Connection, msg *Message) {
	// Query storage for messages after from_id
	messages, err := s.hub.GetMessagesAfter(msg.Channel, msg.FromID, msg.Limit)
	if err != nil {
		log.Printf("Failed to sync: %v", err)
		// Send empty response
		response := Message{
			Type:    "sync",
			Channel: msg.Channel,
			Body:    []byte("[]"),
		}
		conn.Send(response)
		return
	}

	// Serialize messages to JSON
	bodyJSON, err := json.Marshal(messages)
	if err != nil {
		log.Printf("Failed to marshal sync messages: %v", err)
		bodyJSON = []byte("[]")
	}

	// Send response
	response := Message{
		Type:    "sync",
		Channel: msg.Channel,
		Body:    bodyJSON,
	}
	conn.Send(response)

	log.Printf("User %s requested sync for channel %s (%d messages)", conn.userID, msg.Channel, len(messages))
}

// handlePing handles a ping message
func (s *Server) handlePing(conn *Connection) {
	response := Message{Type: "pong"}
	conn.Send(response)
}

// handleSubscribe handles a subscribe request
func (s *Server) handleSubscribe(conn *Connection, msg *Message) {
	// Register subscription in Hub
	s.hub.Subscribe(conn.userID, msg.Channel)

	// Send confirmation
	response := Message{
		Type:    "subscribed",
		Channel: msg.Channel,
	}
	conn.Send(response)
}

// handleUnsubscribe handles an unsubscribe request
func (s *Server) handleUnsubscribe(conn *Connection, msg *Message) {
	// Unregister subscription in Hub
	s.hub.Unsubscribe(conn.userID, msg.Channel)

	// Send confirmation
	response := Message{
		Type:    "unsubscribed",
		Channel: msg.Channel,
	}
	conn.Send(response)
}