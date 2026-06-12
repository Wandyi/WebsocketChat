package hub

import (
	"fmt"
	"log"
	"strings"
	"sync"
	"time"

	"ViTest/WebSocketChat/client"
	"ViTest/WebSocketChat/models"
	"ViTest/WebSocketChat/room"
)

// Hub is the central registry that manages all clients, rooms, and message routing.
type Hub struct {
	mu      sync.RWMutex
	clients map[string]*client.Client // username → client
	rooms   map[string]*room.Room     // room name → room
}

// New creates a hub with a default "general" room.
func New() *Hub {
	h := &Hub{
		clients: make(map[string]*client.Client),
		rooms:   make(map[string]*room.Room),
	}
	h.rooms["general"] = room.New("general", "system")
	return h
}

// Register adds a client to the hub and auto-joins the "general" room.
func (h *Hub) Register(c *client.Client) {
	h.mu.Lock()
	h.clients[c.Username] = c
	h.mu.Unlock()

	log.Printf("[hub] %s connected (total: %d)", c.Username, h.ClientCount())

	// Auto-join general room
	h.joinRoom(c, "general")
}

// Unregister removes a client from the hub and all rooms they were in.
func (h *Hub) Unregister(c *client.Client) {
	h.mu.Lock()
	delete(h.clients, c.Username)
	// Remove from all rooms
	for _, r := range h.rooms {
		if r.RemoveMember(c.Username) {
			h.broadcastToRoomLocked(r.Name, models.OutgoingMessage{
				Type:      models.TypeUserLeft,
				Room:      r.Name,
				Content:   fmt.Sprintf("%s left the room", c.Username),
				From:      "system",
				Timestamp: time.Now(),
			}, "")
		}
	}
	h.mu.Unlock()

	log.Printf("[hub] %s disconnected (total: %d)", c.Username, h.ClientCount())
}

// HandleMessage is the central router — called by the client's ReadPump for every inbound message.
func (h *Hub) HandleMessage(c *client.Client, msg models.IncomingMessage) {
	switch msg.Type {
	case models.TypeSendMessage:
		h.handleSendMessage(c, msg)
	case models.TypeDirectMessage:
		h.handleDirectMessage(c, msg)
	case models.TypeJoinRoom:
		h.joinRoom(c, msg.Room)
	case models.TypeLeaveRoom:
		h.leaveRoom(c, msg.Room)
	case models.TypeCreateRoom:
		h.createRoom(c, msg.Room)
	case models.TypeListRooms:
		h.listRooms(c)
	case models.TypeListUsers:
		h.listUsers(c, msg.Room)
	case models.TypeTyping:
		h.handleTyping(c, msg)
	case models.TypeHistory:
		h.handleHistory(c, msg)
	default:
		c.SendMessage(models.OutgoingMessage{
			Type:      models.TypeError,
			Content:   fmt.Sprintf("unknown message type: %s", msg.Type),
			Timestamp: time.Now(),
		})
	}
}

// OnDisconnect is the callback passed to each client for cleanup.
func (h *Hub) OnDisconnect(c *client.Client) {
	h.Unregister(c)
}

// ── Message Handlers ───────────────────────────────────────────────────

func (h *Hub) handleSendMessage(c *client.Client, msg models.IncomingMessage) {
	if msg.Room == "" || strings.TrimSpace(msg.Content) == "" {
		c.SendMessage(models.OutgoingMessage{
			Type: models.TypeError, Content: "room and content are required", Timestamp: time.Now(),
		})
		return
	}

	h.mu.RLock()
	r, exists := h.rooms[msg.Room]
	h.mu.RUnlock()

	if !exists {
		c.SendMessage(models.OutgoingMessage{
			Type: models.TypeError, Content: fmt.Sprintf("room %q does not exist", msg.Room), Timestamp: time.Now(),
		})
		return
	}

	if !r.IsMember(c.Username) {
		c.SendMessage(models.OutgoingMessage{
			Type: models.TypeError, Content: fmt.Sprintf("you are not a member of %q", msg.Room), Timestamp: time.Now(),
		})
		return
	}

	now := time.Now()
	chatMsg := models.ChatMsg{
		From:      c.Username,
		Content:   msg.Content,
		Room:      msg.Room,
		Timestamp: now,
	}
	r.PushMessage(chatMsg)

	outgoing := models.OutgoingMessage{
		Type:      models.TypeMessage,
		Room:      msg.Room,
		From:      c.Username,
		Content:   msg.Content,
		Timestamp: now,
	}
	h.broadcastToRoom(msg.Room, outgoing, "") // send to everyone including sender
}

func (h *Hub) handleDirectMessage(c *client.Client, msg models.IncomingMessage) {
	if msg.To == "" || strings.TrimSpace(msg.Content) == "" {
		c.SendMessage(models.OutgoingMessage{
			Type: models.TypeError, Content: "'to' and 'content' are required for DMs", Timestamp: time.Now(),
		})
		return
	}

	if msg.To == c.Username {
		c.SendMessage(models.OutgoingMessage{
			Type: models.TypeError, Content: "cannot DM yourself", Timestamp: time.Now(),
		})
		return
	}

	h.mu.RLock()
	target, exists := h.clients[msg.To]
	h.mu.RUnlock()

	if !exists {
		c.SendMessage(models.OutgoingMessage{
			Type: models.TypeError, Content: fmt.Sprintf("user %q is not online", msg.To), Timestamp: time.Now(),
		})
		return
	}

	now := time.Now()
	outgoing := models.OutgoingMessage{
		Type:      models.TypeDM,
		From:      c.Username,
		To:        msg.To,
		Content:   msg.Content,
		Timestamp: now,
	}

	// Send to recipient
	target.SendMessage(outgoing)
	// Echo back to sender so their UI shows the sent message
	c.SendMessage(outgoing)
}

func (h *Hub) handleTyping(c *client.Client, msg models.IncomingMessage) {
	if msg.Room == "" {
		return
	}
	h.broadcastToRoom(msg.Room, models.OutgoingMessage{
		Type:      models.TypeTypingNotify,
		Room:      msg.Room,
		From:      c.Username,
		Timestamp: time.Now(),
	}, c.Username) // exclude sender
}

func (h *Hub) handleHistory(c *client.Client, msg models.IncomingMessage) {
	if msg.Room == "" {
		c.SendMessage(models.OutgoingMessage{
			Type: models.TypeError, Content: "room is required for history", Timestamp: time.Now(),
		})
		return
	}

	h.mu.RLock()
	r, exists := h.rooms[msg.Room]
	h.mu.RUnlock()

	if !exists {
		c.SendMessage(models.OutgoingMessage{
			Type: models.TypeError, Content: fmt.Sprintf("room %q does not exist", msg.Room), Timestamp: time.Now(),
		})
		return
	}

	limit := msg.Limit
	if limit <= 0 {
		limit = 50
	}

	c.SendMessage(models.OutgoingMessage{
		Type:      models.TypeHistoryResp,
		Room:      msg.Room,
		Messages:  r.History(limit),
		Timestamp: time.Now(),
	})
}

// ── Room Management ────────────────────────────────────────────────────

func (h *Hub) joinRoom(c *client.Client, roomName string) {
	if roomName == "" {
		c.SendMessage(models.OutgoingMessage{
			Type: models.TypeError, Content: "room name is required", Timestamp: time.Now(),
		})
		return
	}

	h.mu.RLock()
	r, exists := h.rooms[roomName]
	h.mu.RUnlock()

	if !exists {
		c.SendMessage(models.OutgoingMessage{
			Type: models.TypeError, Content: fmt.Sprintf("room %q does not exist (use create_room first)", roomName), Timestamp: time.Now(),
		})
		return
	}

	if !r.AddMember(c.Username) {
		// Already a member — not an error, just no-op
		return
	}

	// Notify the room
	h.broadcastToRoom(roomName, models.OutgoingMessage{
		Type:      models.TypeUserJoined,
		Room:      roomName,
		From:      "system",
		Content:   fmt.Sprintf("%s joined the room", c.Username),
		Timestamp: time.Now(),
	}, "")

	// Send last 50 messages as history to the joining user
	c.SendMessage(models.OutgoingMessage{
		Type:      models.TypeHistoryResp,
		Room:      roomName,
		Messages:  r.History(50),
		Timestamp: time.Now(),
	})
}

func (h *Hub) leaveRoom(c *client.Client, roomName string) {
	if roomName == "general" {
		c.SendMessage(models.OutgoingMessage{
			Type: models.TypeError, Content: "cannot leave the general room", Timestamp: time.Now(),
		})
		return
	}

	h.mu.RLock()
	r, exists := h.rooms[roomName]
	h.mu.RUnlock()

	if !exists || !r.RemoveMember(c.Username) {
		c.SendMessage(models.OutgoingMessage{
			Type: models.TypeError, Content: fmt.Sprintf("you are not in room %q", roomName), Timestamp: time.Now(),
		})
		return
	}

	h.broadcastToRoom(roomName, models.OutgoingMessage{
		Type:      models.TypeUserLeft,
		Room:      roomName,
		From:      "system",
		Content:   fmt.Sprintf("%s left the room", c.Username),
		Timestamp: time.Now(),
	}, "")

	c.SendMessage(models.OutgoingMessage{
		Type:      models.TypeSystem,
		Room:      roomName,
		Content:   fmt.Sprintf("you left %q", roomName),
		Timestamp: time.Now(),
	})
}

func (h *Hub) createRoom(c *client.Client, roomName string) {
	if roomName == "" {
		c.SendMessage(models.OutgoingMessage{
			Type: models.TypeError, Content: "room name is required", Timestamp: time.Now(),
		})
		return
	}

	h.mu.Lock()
	if _, exists := h.rooms[roomName]; exists {
		h.mu.Unlock()
		c.SendMessage(models.OutgoingMessage{
			Type: models.TypeError, Content: fmt.Sprintf("room %q already exists", roomName), Timestamp: time.Now(),
		})
		return
	}
	r := room.New(roomName, c.Username)
	h.rooms[roomName] = r
	h.mu.Unlock()

	log.Printf("[hub] room %q created by %s", roomName, c.Username)

	// Auto-join the creator
	h.joinRoom(c, roomName)

	// Broadcast new room to all connected clients
	h.broadcastAll(models.OutgoingMessage{
		Type:      models.TypeSystem,
		Content:   fmt.Sprintf("new room %q created by %s", roomName, c.Username),
		Timestamp: time.Now(),
	})
}

func (h *Hub) listRooms(c *client.Client) {
	h.mu.RLock()
	rooms := make([]models.RoomInfo, 0, len(h.rooms))
	for _, r := range h.rooms {
		rooms = append(rooms, r.Info())
	}
	h.mu.RUnlock()

	c.SendMessage(models.OutgoingMessage{
		Type:      models.TypeRoomList,
		Rooms:     rooms,
		Timestamp: time.Now(),
	})
}

func (h *Hub) listUsers(c *client.Client, roomName string) {
	if roomName == "" {
		// List all online users
		h.mu.RLock()
		users := make([]models.UserInfo, 0, len(h.clients))
		for name := range h.clients {
			users = append(users, models.UserInfo{Username: name, Online: true})
		}
		h.mu.RUnlock()

		c.SendMessage(models.OutgoingMessage{
			Type:      models.TypeUserList,
			Users:     users,
			Timestamp: time.Now(),
		})
		return
	}

	h.mu.RLock()
	r, exists := h.rooms[roomName]
	h.mu.RUnlock()

	if !exists {
		c.SendMessage(models.OutgoingMessage{
			Type: models.TypeError, Content: fmt.Sprintf("room %q does not exist", roomName), Timestamp: time.Now(),
		})
		return
	}

	members := r.Members()
	users := make([]models.UserInfo, len(members))
	for i, m := range members {
		users[i] = models.UserInfo{Username: m, Online: true}
	}

	c.SendMessage(models.OutgoingMessage{
		Type:      models.TypeUserList,
		Room:      roomName,
		Users:     users,
		Timestamp: time.Now(),
	})
}

// ── Broadcast Helpers ──────────────────────────────────────────────────

// broadcastToRoom sends a message to all members of a room.
// Pass excludeUser="" to include everyone.
func (h *Hub) broadcastToRoom(roomName string, msg models.OutgoingMessage, excludeUser string) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	h.broadcastToRoomLocked(roomName, msg, excludeUser)
}

// broadcastToRoomLocked requires the caller to hold at least a read lock.
func (h *Hub) broadcastToRoomLocked(roomName string, msg models.OutgoingMessage, excludeUser string) {
	r, exists := h.rooms[roomName]
	if !exists {
		return
	}

	for _, memberName := range r.Members() {
		if memberName == excludeUser {
			continue
		}
		if c, ok := h.clients[memberName]; ok {
			c.SendMessage(msg)
		}
	}
}

// broadcastAll sends a message to every connected client.
func (h *Hub) broadcastAll(msg models.OutgoingMessage) {
	h.mu.RLock()
	defer h.mu.RUnlock()

	for _, c := range h.clients {
		c.SendMessage(msg)
	}
}

// ClientCount returns the total number of connected clients.
func (h *Hub) ClientCount() int {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return len(h.clients)
}

// RoomList returns info for all rooms (used by HTTP handlers).
func (h *Hub) RoomList() []models.RoomInfo {
	h.mu.RLock()
	defer h.mu.RUnlock()

	rooms := make([]models.RoomInfo, 0, len(h.rooms))
	for _, r := range h.rooms {
		rooms = append(rooms, r.Info())
	}
	return rooms
}

// OnlineUsers returns info for all connected users.
func (h *Hub) OnlineUsers() []models.UserInfo {
	h.mu.RLock()
	defer h.mu.RUnlock()

	users := make([]models.UserInfo, 0, len(h.clients))
	for name := range h.clients {
		users = append(users, models.UserInfo{Username: name, Online: true})
	}
	return users
}

// UsernameAvailable checks if a username is not already taken by a connected client.
func (h *Hub) UsernameAvailable(username string) bool {
	h.mu.RLock()
	defer h.mu.RUnlock()
	_, exists := h.clients[username]
	return !exists
}