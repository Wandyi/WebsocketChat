package room

import (
	"sync"
	"time"

	"ViTest/WebSocketChat/models"
)

const maxHistory = 200

// Room represents a chat room / group chat.
type Room struct {
	Name      string
	CreatedBy string
	CreatedAt time.Time

	mu      sync.RWMutex
	members map[string]struct{} // set of usernames currently in the room
	history []models.ChatMsg    // ring buffer of recent messages
}

// New creates a new room.
func New(name, createdBy string) *Room {
	return &Room{
		Name:      name,
		CreatedBy: createdBy,
		CreatedAt: time.Now(),
		members:   make(map[string]struct{}),
		history:   make([]models.ChatMsg, 0, maxHistory),
	}
}

// AddMember joins a user to the room. Returns false if already a member.
func (r *Room) AddMember(username string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()

	if _, exists := r.members[username]; exists {
		return false
	}
	r.members[username] = struct{}{}
	return true
}

// RemoveMember removes a user from the room. Returns false if not a member.
func (r *Room) RemoveMember(username string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()

	if _, exists := r.members[username]; !exists {
		return false
	}
	delete(r.members, username)
	return true
}

// IsMember checks if a user is in the room.
func (r *Room) IsMember(username string) bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	_, exists := r.members[username]
	return exists
}

// Members returns a snapshot of all member usernames.
func (r *Room) Members() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()

	members := make([]string, 0, len(r.members))
	for m := range r.members {
		members = append(members, m)
	}
	return members
}

// MemberCount returns the number of members.
func (r *Room) MemberCount() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.members)
}

// IsEmpty returns true if the room has no members.
func (r *Room) IsEmpty() bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.members) == 0
}

// PushMessage appends a message to the history ring buffer.
func (r *Room) PushMessage(msg models.ChatMsg) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if len(r.history) >= maxHistory {
		// Shift out the oldest message
		r.history = r.history[1:]
	}
	r.history = append(r.history, msg)
}

// History returns the last n messages (or all if n <= 0 or n > len).
func (r *Room) History(n int) []models.ChatMsg {
	r.mu.RLock()
	defer r.mu.RUnlock()

	if n <= 0 || n > len(r.history) {
		n = len(r.history)
	}

	start := len(r.history) - n
	result := make([]models.ChatMsg, n)
	copy(result, r.history[start:])
	return result
}

// Info returns the public metadata for this room.
func (r *Room) Info() models.RoomInfo {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return models.RoomInfo{
		Name:        r.Name,
		MemberCount: len(r.members),
		CreatedBy:   r.CreatedBy,
	}
}