package main

import (
	"fmt"
	"net/http"
	"sync"

	"github.com/gorilla/websocket"
	"github.com/redis/go-redis/v9"
)

var (
	upgrader = websocket.Upgrader{
		CheckOrigin: func(*http.Request) bool { return true },
	}

	redisClient = redis.NewClient(&redis.Options{
		Addr:     "localhost:6379",
		Password: "",
		DB:       0,
	})

	clients   = make(map[*Client]bool)
	clientsMu sync.Mutex
)

type Client struct {
	conn *websocket.Conn
	send chan []byte
}

func HandleWs(w http.ResponseWriter, r *http.Request) {
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		fmt.Println("❌ Failed to upgrade:", err)
		return
	}

	client := &Client{
		conn: conn,
		send: make(chan []byte, 256), // buffered to prevent blocking
	}

	registerClient(client)

	// Start a writer goroutine for this client
	go client.writePump()

	// Subscribe to Redis channel
	pubsub := redisClient.Subscribe(ctx, "messages")
	ch := pubsub.Channel()

	go redisBroadcaster(ch)

	for {
		_, message, err := conn.ReadMessage()
		if err != nil {
			fmt.Println(" Read error:", err)
			unregisterClient(client)
			conn.Close()
			break
		}

		// Publish message to Redis
		redisClient.Publish(ctx, "messages", message)
		fmt.Println("Received from client:", string(message))
	}
}

func (c *Client) writePump() {
	defer func() {
		c.conn.Close()
		unregisterClient(c)
	}()

	for msg := range c.send {
		err := c.conn.WriteMessage(websocket.TextMessage, msg)
		if err != nil {
			fmt.Println(" Write error:", err)
			break
		}
	}
}

func redisBroadcaster(ch <-chan *redis.Message) {
	for msg := range ch {
		broadcastToAll([]byte(msg.Payload))
	}
}

func broadcastToAll(message []byte) {
	clientsMu.Lock()
	defer clientsMu.Unlock()

	for client := range clients {
		select {
		case client.send <- message:
		default:
			close(client.send)
			delete(clients, client)
		}
	}
}

func registerClient(c *Client) {
	clientsMu.Lock()
	defer clientsMu.Unlock()
	clients[c] = true
	fmt.Println(" Client connected:", c.conn.RemoteAddr())
}

func unregisterClient(c *Client) {
	clientsMu.Lock()
	defer clientsMu.Unlock()
	if _, ok := clients[c]; ok {
		delete(clients, c)
		close(c.send)
		fmt.Println("❌ Client disconnected:", c.conn.RemoteAddr())
	}
}
