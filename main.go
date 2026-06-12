package main

import (
	"log"
	"net/http"
	"os"

	"ViTest/WebSocketChat/handler"
	"ViTest/WebSocketChat/hub"
)

func main() {
	port := os.Getenv("PORT")
	if port == "" {
		port = "8085"
	}

	h := hub.New()
	hdl := handler.New(h)

	mux := http.NewServeMux()
	hdl.SetupRoutes(mux)

	log.Printf("Chat server starting on :%s", port)
	log.Printf("Open http://localhost:%s in your browser", port)

	if err := http.ListenAndServe(":"+port, mux); err != nil {
		log.Fatal(err)
	}
}