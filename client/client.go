package client

import (
	"encoding/json"
	"log"
	"sync"
	"time"

	"ViTest/WebSocketChat/models"

	"github.com/gorilla/websocket"
)

const (
	// Time allowed to write a message to the peer.
	writeWait = 10 * time.Second

	// Time allowed to read the next pong message from the peer.
	pongWait = 60 * time.Second

	// Send pings to peer at this interval. Must be less than pongWait.
	pingPeriod = (pongWait * 9) / 10

	// Maximum message size allowed from peer.
	maxMessageSize = 4096

	// Send channel buffer size.
	sendBufferSize = 256
)

// MessageHandler is the callback the hub provides to process incoming messages.
type MessageHandler func(c *Client, msg models.IncomingMessage)

// DisconnectHandler is called when a client disconnects.
type DisconnectHandler func(c *Client)

// Client represents a single WebSocket connection.
type Client struct {
	Username string
	Conn     *websocket.Conn
	Send     chan []byte // buffered channel of outbound messages

	onMessage    MessageHandler
	onDisconnect DisconnectHandler

	closeOnce sync.Once
}

// New creates a new Client.
func New(conn *websocket.Conn, username string, onMsg MessageHandler, onDisconnect DisconnectHandler) *Client {
	return &Client{
		Username:     username,
		Conn:         conn,
		Send:         make(chan []byte, sendBufferSize),
		onMessage:    onMsg,
		onDisconnect: onDisconnect,
	}
}

// SendMessage serializes an OutgoingMessage and enqueues it.
// Non-blocking: drops the message if the send buffer is full (slow client).
func (c *Client) SendMessage(msg models.OutgoingMessage) {
	data, err := json.Marshal(msg)
	if err != nil {
		log.Printf("[client:%s] marshal error: %v", c.Username, err)
		return
	}

	select {
	case c.Send <- data:
	default:
		log.Printf("[client:%s] send buffer full, dropping message", c.Username)
	}
}

// ReadPump reads messages from the WebSocket connection.
// Must be run in its own goroutine. One ReadPump per client.
func (c *Client) ReadPump() {
	defer func() {
		c.onDisconnect(c)
		c.Close()
	}()

	c.Conn.SetReadLimit(maxMessageSize)
	c.Conn.SetReadDeadline(time.Now().Add(pongWait))
	c.Conn.SetPongHandler(func(string) error {
		c.Conn.SetReadDeadline(time.Now().Add(pongWait))
		return nil
	})

	for {
		_, data, err := c.Conn.ReadMessage()
		if err != nil {
			if websocket.IsUnexpectedCloseError(err, websocket.CloseGoingAway, websocket.CloseNormalClosure) {
				log.Printf("[client:%s] read error: %v", c.Username, err)
			}
			return
		}

		var msg models.IncomingMessage
		if err := json.Unmarshal(data, &msg); err != nil {
			c.SendMessage(models.OutgoingMessage{
				Type:      models.TypeError,
				Content:   "invalid message format: " + err.Error(),
				Timestamp: time.Now(),
			})
			continue
		}

		c.onMessage(c, msg)
	}
}

// WritePump writes messages from the Send channel to the WebSocket connection.
// Also handles periodic pings to keep the connection alive.
// Must be run in its own goroutine. One WritePump per client.
func (c *Client) WritePump() {
	ticker := time.NewTicker(pingPeriod)
	defer func() {
		ticker.Stop()
		c.Close()
	}()

	for {
		select {
		case data, ok := <-c.Send:
			c.Conn.SetWriteDeadline(time.Now().Add(writeWait))
			if !ok {
				// Hub closed the channel.
				c.Conn.WriteMessage(websocket.CloseMessage, nil)
				return
			}

			w, err := c.Conn.NextWriter(websocket.TextMessage)
			if err != nil {
				return
			}
			w.Write(data)

			// Drain queued messages into the same write frame for efficiency.
			n := len(c.Send)
			for i := 0; i < n; i++ {
				w.Write([]byte("\n"))
				w.Write(<-c.Send)
			}

			if err := w.Close(); err != nil {
				return
			}

		case <-ticker.C:
			c.Conn.SetWriteDeadline(time.Now().Add(writeWait))
			if err := c.Conn.WriteMessage(websocket.PingMessage, nil); err != nil {
				return
			}
		}
	}
}

// Close cleanly shuts down the client connection (idempotent).
func (c *Client) Close() {
	c.closeOnce.Do(func() {
		close(c.Send)
		c.Conn.Close()
	})
}