package handler

import (
	"encoding/json"
	"log"
	"net/http"
	"strings"

	"ViTest/WebSocketChat/client"
	"ViTest/WebSocketChat/hub"

	"github.com/gorilla/websocket"
)

var upgrader = websocket.Upgrader{
	ReadBufferSize:  1024,
	WriteBufferSize: 1024,
	CheckOrigin:     func(r *http.Request) bool { return true }, // allow all origins for dev
}

// Handler holds the hub and exposes HTTP/WS endpoints.
type Handler struct {
	hub *hub.Hub
}

// New creates a new Handler.
func New(h *hub.Hub) *Handler {
	return &Handler{hub: h}
}

// SetupRoutes registers all HTTP routes on the given mux.
func (h *Handler) SetupRoutes(mux *http.ServeMux) {
	mux.HandleFunc("/ws", h.HandleWebSocket)
	mux.HandleFunc("/api/rooms", h.HandleListRooms)
	mux.HandleFunc("/api/users", h.HandleListUsers)
	mux.HandleFunc("/", h.HandleChatUI)
}

// HandleWebSocket upgrades the HTTP connection to WebSocket.
// The username is passed as a query parameter: /ws?username=alice
func (h *Handler) HandleWebSocket(w http.ResponseWriter, r *http.Request) {
	username := strings.TrimSpace(r.URL.Query().Get("username"))
	if username == "" {
		http.Error(w, `{"error":"username query parameter is required"}`, http.StatusBadRequest)
		return
	}

	if !h.hub.UsernameAvailable(username) {
		http.Error(w, `{"error":"username already taken"}`, http.StatusConflict)
		return
	}

	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Printf("[handler] websocket upgrade error: %v", err)
		return
	}

	c := client.New(conn, username, h.hub.HandleMessage, h.hub.OnDisconnect)
	h.hub.Register(c)

	// Start read/write pumps in their own goroutines
	go c.WritePump()
	go c.ReadPump()
}

// HandleListRooms returns JSON list of all rooms.
func (h *Handler) HandleListRooms(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(h.hub.RoomList())
}

// HandleListUsers returns JSON list of all online users.
func (h *Handler) HandleListUsers(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(h.hub.OnlineUsers())
}

// HandleChatUI serves the embedded HTML chat interface.
func (h *Handler) HandleChatUI(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/" {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Write([]byte(chatHTML))
}

const chatHTML = `<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>Go WebSocket Chat</title>
<style>
  * { margin: 0; padding: 0; box-sizing: border-box; }
  body { font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', sans-serif; background: #1a1a2e; color: #eee; height: 100vh; display: flex; flex-direction: column; }

  /* Login overlay */
  #login-overlay { position: fixed; inset: 0; background: #1a1a2e; display: flex; align-items: center; justify-content: center; z-index: 100; }
  #login-box { background: #16213e; padding: 2rem; border-radius: 12px; text-align: center; }
  #login-box h1 { margin-bottom: 1rem; color: #e94560; }
  #login-box input { padding: 0.7rem 1rem; border-radius: 8px; border: 1px solid #0f3460; background: #1a1a2e; color: #eee; font-size: 1rem; width: 250px; }
  #login-box button { margin-top: 0.8rem; padding: 0.7rem 2rem; border-radius: 8px; border: none; background: #e94560; color: white; font-size: 1rem; cursor: pointer; }

  /* Main layout */
  #app { display: none; height: 100vh; flex-direction: row; }
  #sidebar { width: 240px; background: #16213e; display: flex; flex-direction: column; border-right: 1px solid #0f3460; }
  #sidebar h3 { padding: 1rem; color: #e94560; border-bottom: 1px solid #0f3460; }
  #room-list, #user-list { flex: 1; overflow-y: auto; padding: 0.5rem; }
  .room-item, .user-item { padding: 0.5rem 0.8rem; margin: 2px 0; border-radius: 6px; cursor: pointer; font-size: 0.9rem; }
  .room-item:hover, .user-item:hover { background: #0f3460; }
  .room-item.active { background: #e94560; color: white; }
  .online-dot { display: inline-block; width: 8px; height: 8px; border-radius: 50%; background: #4caf50; margin-right: 6px; }

  #sidebar-section-label { padding: 0.6rem 1rem 0.3rem; font-size: 0.75rem; text-transform: uppercase; color: #888; border-top: 1px solid #0f3460; }
  #new-room-input { margin: 0.5rem; padding: 0.4rem 0.6rem; border-radius: 6px; border: 1px solid #0f3460; background: #1a1a2e; color: #eee; font-size: 0.85rem; }

  /* Chat area */
  #chat-area { flex: 1; display: flex; flex-direction: column; }
  #chat-header { padding: 0.8rem 1rem; background: #16213e; border-bottom: 1px solid #0f3460; font-weight: bold; }
  #messages { flex: 1; overflow-y: auto; padding: 1rem; display: flex; flex-direction: column; gap: 0.4rem; }
  .msg { max-width: 70%; padding: 0.5rem 0.8rem; border-radius: 10px; font-size: 0.9rem; line-height: 1.4; }
  .msg-self { align-self: flex-end; background: #e94560; color: white; }
  .msg-other { align-self: flex-start; background: #16213e; }
  .msg-system { align-self: center; background: none; color: #888; font-size: 0.8rem; font-style: italic; }
  .msg-dm { border: 1px dashed #e94560; }
  .msg-from { font-size: 0.75rem; color: #aaa; margin-bottom: 2px; }
  .msg-time { font-size: 0.65rem; color: #666; margin-top: 2px; text-align: right; }
  #typing-indicator { padding: 0.3rem 1rem; font-size: 0.8rem; color: #888; height: 1.5rem; }

  /* Input */
  #input-area { display: flex; padding: 0.8rem; gap: 0.5rem; background: #16213e; border-top: 1px solid #0f3460; }
  #msg-input { flex: 1; padding: 0.7rem 1rem; border-radius: 8px; border: 1px solid #0f3460; background: #1a1a2e; color: #eee; font-size: 0.95rem; }
  #send-btn { padding: 0.7rem 1.5rem; border-radius: 8px; border: none; background: #e94560; color: white; font-size: 0.95rem; cursor: pointer; }

  /* DM input */
  #dm-bar { display: none; padding: 0.4rem 1rem; background: #0f3460; font-size: 0.85rem; }
  #dm-bar span { cursor: pointer; margin-left: 1rem; color: #e94560; }
</style>
</head>
<body>

<div id="login-overlay">
  <div id="login-box">
    <h1>Chat</h1>
    <p style="margin-bottom:1rem;color:#aaa;">Pick a username to join</p>
    <input id="username-input" placeholder="Username" autofocus>
    <br>
    <button onclick="connect()">Join</button>
    <p id="login-error" style="color:#e94560;margin-top:0.5rem;"></p>
  </div>
</div>

<div id="app">
  <div id="sidebar">
    <h3>Rooms</h3>
    <div id="room-list"></div>
    <input id="new-room-input" placeholder="New room name..." onkeydown="if(event.key==='Enter')createRoom()">
    <div id="sidebar-section-label">Online Users</div>
    <div id="user-list"></div>
  </div>

  <div id="chat-area">
    <div id="chat-header">general</div>
    <div id="dm-bar"><span id="dm-label"></span><span onclick="closeDM()">close</span></div>
    <div id="messages"></div>
    <div id="typing-indicator"></div>
    <div id="input-area">
      <input id="msg-input" placeholder="Type a message..." onkeydown="onInputKey(event)">
      <button id="send-btn" onclick="sendMessage()">Send</button>
    </div>
  </div>
</div>

<script>
let ws, username, currentRoom = 'general', dmTarget = null;
let typingTimeout;

function connect() {
  username = document.getElementById('username-input').value.trim();
  if (!username) return;

  const proto = location.protocol === 'https:' ? 'wss' : 'ws';
  ws = new WebSocket(proto + '://' + location.host + '/ws?username=' + encodeURIComponent(username));

  ws.onopen = () => {
    document.getElementById('login-overlay').style.display = 'none';
    document.getElementById('app').style.display = 'flex';
    ws.send(JSON.stringify({type:'list_rooms'}));
    ws.send(JSON.stringify({type:'list_users'}));
  };

  ws.onerror = () => {
    document.getElementById('login-error').textContent = 'Connection failed or username taken.';
  };

  ws.onclose = () => {
    document.getElementById('login-overlay').style.display = 'flex';
    document.getElementById('app').style.display = 'none';
    document.getElementById('login-error').textContent = 'Disconnected.';
  };

  ws.onmessage = (evt) => {
    // WritePump may batch messages separated by newlines
    evt.data.split('\n').forEach(line => {
      if (!line.trim()) return;
      handleMessage(JSON.parse(line));
    });
  };
}

function handleMessage(msg) {
  switch(msg.type) {
    case 'message':
      if (msg.room === currentRoom && !dmTarget) appendMsg(msg);
      break;
    case 'dm':
      if (dmTarget === msg.from || dmTarget === msg.to || msg.from === username) appendDM(msg);
      break;
    case 'system': case 'user_joined': case 'user_left':
      if (!msg.room || msg.room === currentRoom) appendSystem(msg.content);
      ws.send(JSON.stringify({type:'list_rooms'}));
      ws.send(JSON.stringify({type:'list_users'}));
      break;
    case 'room_list':
      renderRooms(msg.rooms || []);
      break;
    case 'user_list':
      renderUsers(msg.users || []);
      break;
    case 'history_response':
      if (msg.room === currentRoom) {
        clearMessages();
        (msg.messages || []).forEach(m => appendMsg({...m, room: msg.room, type:'message'}));
      }
      break;
    case 'typing_notify':
      if (msg.room === currentRoom && msg.from !== username) showTyping(msg.from);
      break;
    case 'error':
      appendSystem('Error: ' + msg.content);
      break;
  }
}

function sendMessage() {
  const input = document.getElementById('msg-input');
  const text = input.value.trim();
  if (!text || !ws) return;

  if (dmTarget) {
    ws.send(JSON.stringify({type:'direct_message', to: dmTarget, content: text}));
  } else {
    ws.send(JSON.stringify({type:'send_message', room: currentRoom, content: text}));
  }
  input.value = '';
}

function onInputKey(e) {
  if (e.key === 'Enter') { sendMessage(); return; }
  if (!dmTarget && ws) {
    clearTimeout(typingTimeout);
    ws.send(JSON.stringify({type:'typing', room: currentRoom}));
  }
}

function switchRoom(name) {
  dmTarget = null;
  document.getElementById('dm-bar').style.display = 'none';
  currentRoom = name;
  document.getElementById('chat-header').textContent = name;
  document.querySelectorAll('.room-item').forEach(el => el.classList.toggle('active', el.dataset.room === name));
  clearMessages();
  ws.send(JSON.stringify({type:'join_room', room: name}));
}

function openDM(target) {
  if (target === username) return;
  dmTarget = target;
  currentRoom = '';
  document.getElementById('dm-bar').style.display = 'block';
  document.getElementById('dm-label').textContent = 'DM with ' + target;
  document.getElementById('chat-header').textContent = 'DM: ' + target;
  document.querySelectorAll('.room-item').forEach(el => el.classList.remove('active'));
  clearMessages();
}

function closeDM() {
  dmTarget = null;
  document.getElementById('dm-bar').style.display = 'none';
  switchRoom('general');
}

function createRoom() {
  const input = document.getElementById('new-room-input');
  const name = input.value.trim();
  if (!name || !ws) return;
  ws.send(JSON.stringify({type:'create_room', room: name}));
  input.value = '';
}

function renderRooms(rooms) {
  const el = document.getElementById('room-list');
  el.innerHTML = rooms.map(r =>
    '<div class="room-item' + (r.name === currentRoom ? ' active' : '') + '" data-room="' + r.name + '" onclick="switchRoom(\'' + r.name + '\')">'
    + r.name + ' <span style="color:#888;font-size:0.8rem;">(' + r.member_count + ')</span></div>'
  ).join('');
}

function renderUsers(users) {
  const el = document.getElementById('user-list');
  el.innerHTML = users.map(u =>
    '<div class="user-item" onclick="openDM(\'' + u.username + '\')">'
    + '<span class="online-dot"></span>' + u.username + (u.username === username ? ' (you)' : '') + '</div>'
  ).join('');
}

function appendMsg(msg) {
  const el = document.getElementById('messages');
  const isSelf = msg.from === username;
  const time = msg.timestamp ? new Date(msg.timestamp).toLocaleTimeString() : '';
  el.innerHTML += '<div class="msg ' + (isSelf ? 'msg-self' : 'msg-other') + '">'
    + (!isSelf ? '<div class="msg-from">' + msg.from + '</div>' : '')
    + msg.content
    + '<div class="msg-time">' + time + '</div></div>';
  el.scrollTop = el.scrollHeight;
}

function appendDM(msg) {
  const el = document.getElementById('messages');
  const isSelf = msg.from === username;
  const time = msg.timestamp ? new Date(msg.timestamp).toLocaleTimeString() : '';
  el.innerHTML += '<div class="msg msg-dm ' + (isSelf ? 'msg-self' : 'msg-other') + '">'
    + '<div class="msg-from">DM ' + (isSelf ? 'to ' + msg.to : 'from ' + msg.from) + '</div>'
    + msg.content
    + '<div class="msg-time">' + time + '</div></div>';
  el.scrollTop = el.scrollHeight;
}

function appendSystem(text) {
  const el = document.getElementById('messages');
  el.innerHTML += '<div class="msg msg-system">' + text + '</div>';
  el.scrollTop = el.scrollHeight;
}

function clearMessages() {
  document.getElementById('messages').innerHTML = '';
}

let typingClearTimeout;
function showTyping(who) {
  const el = document.getElementById('typing-indicator');
  el.textContent = who + ' is typing...';
  clearTimeout(typingClearTimeout);
  typingClearTimeout = setTimeout(() => el.textContent = '', 2000);
}

document.getElementById('username-input').addEventListener('keydown', e => { if (e.key === 'Enter') connect(); });
</script>
</body>
</html>`