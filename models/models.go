package models

import "time"

// ── Client → Server message types ──────────────────────────────────────
const (
	TypeJoinRoom      = "join_room"
	TypeLeaveRoom     = "leave_room"
	TypeSendMessage   = "send_message"
	TypeCreateRoom    = "create_room"
	TypeDirectMessage = "direct_message"
	TypeListRooms     = "list_rooms"
	TypeListUsers     = "list_users"
	TypeTyping        = "typing"
	TypeHistory       = "history"
)

// ── Server → Client message types ──────────────────────────────────────
const (
	TypeMessage      = "message"
	TypeSystem       = "system"
	TypeDM           = "dm"
	TypeRoomList     = "room_list"
	TypeUserList     = "user_list"
	TypeUserJoined   = "user_joined"
	TypeUserLeft     = "user_left"
	TypeTypingNotify = "typing_notify"
	TypeHistoryResp  = "history_response"
	TypeError        = "error"
)

// IncomingMessage is the envelope for every client → server WebSocket frame.
type IncomingMessage struct {
	Type     string `json:"type"`
	Room     string `json:"room,omitempty"`
	Content  string `json:"content,omitempty"`
	To       string `json:"to,omitempty"`       // for direct messages
	Username string `json:"username,omitempty"` // set on initial join
	Limit    int    `json:"limit,omitempty"`    // for history requests
}

// OutgoingMessage is the envelope for every server → client WebSocket frame.
type OutgoingMessage struct {
	Type      string    `json:"type"`
	Room      string    `json:"room,omitempty"`
	From      string    `json:"from,omitempty"`
	To        string    `json:"to,omitempty"`
	Content   string    `json:"content,omitempty"`
	Timestamp time.Time `json:"timestamp"`
	// Payload fields for list-type responses
	Rooms    []RoomInfo `json:"rooms,omitempty"`
	Users    []UserInfo `json:"users,omitempty"`
	Messages []ChatMsg  `json:"messages,omitempty"`
}

// ChatMsg is a persisted chat message (used for history).
type ChatMsg struct {
	From      string    `json:"from"`
	Content   string    `json:"content"`
	Room      string    `json:"room"`
	Timestamp time.Time `json:"timestamp"`
}

// RoomInfo is the public metadata for a room.
type RoomInfo struct {
	Name        string `json:"name"`
	MemberCount int    `json:"member_count"`
	CreatedBy   string `json:"created_by"`
}

// UserInfo is the public metadata for a connected user.
type UserInfo struct {
	Username string `json:"username"`
	Online   bool   `json:"online"`
}