package main

import (
	"encoding/json"
	"fmt"
	"html/template"
	"net/http"
	"time"

	"math/rand"
	"sync"
	"sync/atomic"

	"github.com/gorilla/websocket"
)

var upgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool {
		return true
	},
	ReadBufferSize:  1024,
	WriteBufferSize: 1024,
}

type Client struct {
	conn *websocket.Conn
	send chan []byte
	mu   sync.Mutex
	id   string
	roll int
	rolled bool
	canChat bool
}

type Hub struct {
	Clients    map[*Client]bool
	Broadcast  chan []byte
	Register   chan *Client
	Unregister chan *Client
	mu         sync.RWMutex
	winnerID   string
	roundActive bool
}

func newHub() *Hub {
	return &Hub{
		Clients:    make(map[*Client]bool),
		Broadcast:  make(chan []byte),
		Register:   make(chan *Client),
		Unregister: make(chan *Client),
	}
}

func (hub *Hub) run() {
	for {
		select {
		case client := <-hub.Register:
			hub.mu.Lock()
			hub.Clients[client] = true
			count := len(hub.Clients)
			hub.resetRoundLocked()
			hub.mu.Unlock()
			fmt.Printf("Client connected. Clients: %d\n", count)
			go hub.broadcastState()
		case client := <-hub.Unregister:
			hub.mu.Lock()
			if _, ok := hub.Clients[client]; ok {
				delete(hub.Clients, client)
				close(client.send)
			}
			count := len(hub.Clients)
			hub.resetRoundLocked()
			hub.mu.Unlock()
			fmt.Printf("Client disconnected. Clients: %d\n", count)
			go hub.broadcastState()
		case message := <-hub.Broadcast:
			hub.mu.RLock()
			for client := range hub.Clients {
				select {
				case client.send <- message:
				default:
					go func(client *Client) {
						client.Close()
						hub.Unregister <- client
					}(client)
				}
			}
			hub.mu.RUnlock()
		}
	}
}

func (hub *Hub) resetRoundLocked() {
	numClients := len(hub.Clients)
	if numClients >= 2 && numClients <= 4 {
		// start new round
		hub.roundActive = true
		hub.winnerID = ""
		for c := range hub.Clients {
			c.rolled = false
			c.roll = -1
			c.canChat = false
		}
	} else {
		// stop round and revoke chat
		hub.roundActive = false
		hub.winnerID = ""
		for c := range hub.Clients {
			c.canChat = false
		}
	}
}

func (hub *Hub) broadcastState() {
	type clientState struct {
		ID string `json:"id"`
		Rolled bool `json:"rolled"`
		Roll int `json:"roll"`
		CanChat bool `json:"canChat"`
	}
	hub.mu.RLock()
	clients := make([]clientState, 0, len(hub.Clients))
	for c := range hub.Clients {
		clients = append(clients, clientState{ID: c.id, Rolled: c.rolled, Roll: c.roll, CanChat: c.canChat})
	}
	payload := map[string]interface{}{
		"type": "state",
		"data": map[string]interface{}{
			"clients": clients,
			"winnerId": hub.winnerID,
			"roundActive": hub.roundActive,
			"connected": len(hub.Clients),
		},
	}
	hub.mu.RUnlock()
	b, _ := json.Marshal(payload)
	hub.Broadcast <- b
}

func (client *Client) Close() {
	client.mu.Lock()
	defer client.mu.Unlock()

	if client.conn != nil {
		client.conn.Close()
		client.conn = nil
	}
}

func (client *Client) ReadPump(hub *Hub) {
	defer func() {
		hub.Unregister <- client
		client.conn.Close()
	}()

	client.conn.SetReadLimit(512)
	client.conn.SetReadDeadline(time.Now().Add(60 * time.Second))
	client.conn.SetPongHandler(func(string) error {
		client.conn.SetReadDeadline(time.Now().Add(60 * time.Second))
		return nil
	})

	for {
		_, message, err := client.conn.ReadMessage()
		if err != nil {
			if websocket.IsUnexpectedCloseError(err, websocket.CloseGoingAway, websocket.CloseAbnormalClosure) {
				fmt.Println(err)
			}
			break
		}
		var env struct {
			Type string `json:"type"`
			Data json.RawMessage `json:"data"`
		}
		if err := json.Unmarshal(message, &env); err != nil {
			continue
		}
		switch env.Type {
		case "roll":
			hub.mu.Lock()
			canRoll := hub.roundActive && len(hub.Clients) == 3 && !client.rolled
			if canRoll {
				client.roll = rand.Intn(13)
				client.rolled = true
				allRolled := true
				var winner *Client
				best := -1
				for c := range hub.Clients {
					if !c.rolled {
						allRolled = false
					}
					if c.rolled && c.roll > best {
						best = c.roll
						winner = c
					}
				}
				if allRolled && winner != nil {
					for c := range hub.Clients {
						c.canChat = (c == winner)
					}
					hub.winnerID = winner.id
				}
			}
			hub.mu.Unlock()
			hub.broadcastState()
		case "chat":
			var payload struct{ Text string `json:"text"` }
			if err := json.Unmarshal(env.Data, &payload); err != nil {
				continue
			}
			hub.mu.RLock()
			allowed := client.canChat
			fromID := client.id
			hub.mu.RUnlock()
			if !allowed {
				continue
			}
			resp := map[string]interface{}{
				"type": "chat",
				"data": map[string]interface{}{
					"from": fromID,
					"text": payload.Text,
				},
			}
			b, _ := json.Marshal(resp)
			hub.Broadcast <- b
		}
	}
}

func (client *Client) WritePump() {
	ticker := time.NewTicker(30 * time.Second)
	defer func() {
		ticker.Stop()
		client.Close()
	}()

	for {
		select {
		case message, ok := <-client.send:
			client.conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
			if !ok {

				client.conn.WriteMessage(websocket.CloseMessage, []byte{})
				return
			}

			w, err := client.conn.NextWriter(websocket.TextMessage)
			if err != nil {
				fmt.Println(err)
				return
			}
			w.Write(message)

			n := len(client.send)
			for i := 0; i < n; i++ {
				w.Write(<-client.send)
			}

			if err := w.Close(); err != nil {
				fmt.Println(err)
				return
			}

		case <-ticker.C:
			client.conn.SetWriteDeadline(time.Now().Add(time.Second * 10))
			if err := client.conn.WriteMessage(websocket.PingMessage, nil); err != nil {
				fmt.Println(err)
				return
			}
		}
	}
}

func ServeWS(hub *Hub, w http.ResponseWriter, r *http.Request) {
	if !websocket.IsWebSocketUpgrade(r) {
		http.Error(w, "Is not websocket", http.StatusBadRequest)
		return
	}

	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		fmt.Println(err)
		return
	}

	client := &Client{
		conn: conn,
		send: make(chan []byte, 256),
		id:   newClientID(),
		roll: -1,
	}
	hub.Register <- client

	welcome := map[string]interface{}{
		"type": "welcome",
		"data": map[string]interface{}{
			"id": client.id,
		},
	}
	if b, err := json.Marshal(welcome); err == nil {
		client.send <- b
	}
	go hub.broadcastState()

	go client.ReadPump(hub)
	go client.WritePump()
}

func Index(w http.ResponseWriter, r *http.Request) {
	tmpl, err := template.ParseFiles("templates/index.html")
	if err != nil {
		fmt.Println(err)
		return
	}
	if err := tmpl.Execute(w, nil); err != nil {
		fmt.Println(err)
	}
}

func main() {
	rand.Seed(time.Now().UnixNano())
	hub := newHub()
	go hub.run()

	http.HandleFunc("/ws", func(w http.ResponseWriter, r *http.Request) {
		ServeWS(hub, w, r)
	})

	http.HandleFunc("/", Index)

	// go func() {
	// 	timer := time.NewTicker(time.Second * 5)
	// 	defer timer.Stop()

	// 	for range timer.C {
	// 		message := fmt.Sprintf("Server time: %v", time.Now().Format(time.RFC3339))
	// 		hub.Broadcast <- []byte(message)
	// 	}
	// }()

	fmt.Println("server running on :8080")
	if err := http.ListenAndServe(":8080", nil); err != nil {
		fmt.Println("server error:", err)
	}
}

var idCounter uint64

func newClientID() string {
	v := atomic.AddUint64(&idCounter, 1)
	return fmt.Sprintf("c%v", v)
}
