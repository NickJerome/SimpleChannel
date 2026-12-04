package ws

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"s3chan/internal/config"
)

var upgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool {
		return true // TODO: Add proper origin checking in production
	},
}

// Server handles WebSocket connections
type Server struct {
	cfg         *config.Config
	connections map[string]*Connection // user_id -> connection
	mu          sync.RWMutex
	hub         *Hub
}

// NewServer creates a new WebSocket server
func NewServer(cfg *config.Config, hub *Hub) *Server {
	return &Server{
		cfg:         cfg,
		connections: make(map[string]*Connection),
		hub:         hub,
	}
}

// Start starts the WebSocket server
func (s *Server) Start(ctx context.Context) error {
	http.HandleFunc("/ws", s.handleWebSocket)

	log.Printf("WebSocket server listening on %s", s.cfg.ListenAddr)

	server := &http.Server{
		Addr:    s.cfg.ListenAddr,
		Handler: nil,
	}

	go func() {
		if err := server.ListenAndServe(); err != http.ErrServerClosed {
			log.Printf("HTTP server error: %v", err)
		}
	}()

	<-ctx.Done()
	return server.Shutdown(context.Background())
}

// handleWebSocket handles a new WebSocket connection
func (s *Server) handleWebSocket(w http.ResponseWriter, r *http.Request) {
	// TODO: Authenticate user (for now, skip auth)
	userID := "user-" + r.RemoteAddr // Temporary: use remote addr as user ID

	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Printf("WebSocket upgrade error: %v", err)
		return
	}

	// Create connection
	c := &Connection{
		userID:      userID,
		conn:        conn,
		batchBuffer: NewBatchBuffer(20, 64*1024, 50), // 20 messages, 64KB, 50ms
		doneCh:      make(chan struct{}),
		server:      s,
	}

	// Register connection
	s.mu.Lock()
	s.connections[userID] = c
	s.mu.Unlock()

	log.Printf("User %s connected", userID)

	// Start reader and writer goroutines
	go c.readPump()
	go c.writePump()

	// Wait for connection to close
	<-c.doneCh

	// Unregister connection
	s.mu.Lock()
	delete(s.connections, userID)
	s.mu.Unlock()

	log.Printf("User %s disconnected", userID)
}

// Connection represents a single WebSocket connection
type Connection struct {
	userID      string
	conn        *websocket.Conn
	batchBuffer *BatchBuffer
	doneCh      chan struct{}
	server      *Server
	closeOnce   sync.Once
}

// readPump reads messages from the WebSocket connection
func (c *Connection) readPump() {
	defer func() {
		c.close()
	}()

	for {
		_, message, err := c.conn.ReadMessage()
		if err != nil {
			if websocket.IsUnexpectedCloseError(err, websocket.CloseNormalClosure) {
				log.Printf("User %s read error: %v", c.userID, err)
			} else {
				log.Printf("User %s closed connection normally", c.userID)
			}
			return
		}

		// Parse message
		var msg Message
		if err := json.Unmarshal(message, &msg); err != nil {
			log.Printf("User %s invalid message: %v", c.userID, err)
			continue
		}

		// Handle message
		c.server.handleMessage(c, &msg)
	}
}

// writePump writes messages to the WebSocket connection using batch buffer
func (c *Connection) writePump() {
	ticker := time.NewTicker(25 * time.Second)
	flushTicker := time.NewTicker(50 * time.Millisecond) // Check for time-based flush
	defer func() {
		ticker.Stop()
		flushTicker.Stop()
		c.close()
	}()

	for {
		select {
		case <-c.batchBuffer.flushCh:
			// Buffer signaled flush (size threshold reached)
			c.flushBuffer()

		case <-flushTicker.C:
			// Check if buffer should flush due to time
			if c.batchBuffer.ShouldFlushTime() {
				c.flushBuffer()
			}

		case <-ticker.C:
			// Send ping
			pingMsg := Message{Type: "ping"}
			data, _ := json.Marshal(pingMsg)
			if err := c.conn.WriteMessage(websocket.TextMessage, data); err != nil {
				log.Printf("User %s ping error: %v", c.userID, err)
				return
			}

		case <-c.doneCh:
			return
		}
	}
}

// flushBuffer flushes the batch buffer and sends all messages
func (c *Connection) flushBuffer() {
	msgs, size := c.batchBuffer.Flush()
	if len(msgs) == 0 {
		return
	}

	// For now, send each message individually
	// TODO: Optimize to send all messages in one WebSocket frame if possible
	for _, msg := range msgs {
		if err := c.conn.WriteMessage(websocket.TextMessage, msg); err != nil {
			log.Printf("User %s batch write error: %v", c.userID, err)
			return
		}
	}

	log.Printf("User %s flushed batch: %d messages, %d bytes", c.userID, len(msgs), size)
}

// close closes the connection
func (c *Connection) close() {
	c.closeOnce.Do(func() {
		close(c.doneCh)
		// Send close control message
		c.conn.WriteControl(websocket.CloseMessage,
			websocket.FormatCloseMessage(websocket.CloseNormalClosure, "closing"),
			time.Now().Add(time.Second))
		c.conn.Close()
	})
}

// Send sends a message to the connection (non-blocking, adds to batch buffer)
func (c *Connection) Send(msg Message) error {
	data, err := json.Marshal(msg)
	if err != nil {
		return err
	}

	// Add to batch buffer (non-blocking)
	c.batchBuffer.Add(data)

	return nil
}

// Message represents a WebSocket message
type Message struct {
	Type        string          `json:"type"`
	Channel     string          `json:"channel,omitempty"`
	MsgUID      string          `json:"msg_uid,omitempty"`
	Body        json.RawMessage `json:"body,omitempty"`
	Kind        int             `json:"kind,omitempty"`
	RecipientID string          `json:"recipient_id,omitempty"`
	ID          int64           `json:"id,omitempty"`
	Sender      string          `json:"sender,omitempty"`
	Timestamp   int64           `json:"ts,omitempty"`
	FromID      int64           `json:"from_id,omitempty"`
	Limit       int             `json:"limit,omitempty"`
}

// Errors
var (
	ErrConnectionClosed = fmt.Errorf("connection closed")
	ErrQueueFull        = fmt.Errorf("send queue full")
)