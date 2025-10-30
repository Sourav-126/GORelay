package main

import (
	"fmt"
	"net/http"
	"os"
)

func main() {
	// Read port from environment variable, default to 8080
	port := os.Getenv("PORT")
	if port == "" {
		port = "8081"
	}

	http.HandleFunc("/ws", HandleWs)
	fmt.Printf("🚀 WebSocket Server Started on :%s\n", port)
	if err := http.ListenAndServe(":"+port, nil); err != nil {
		fmt.Println("❌ Server error:", err)
	}
}
