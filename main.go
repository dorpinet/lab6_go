package main

import (
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"runtime"
	"time"
)
type stats struct {
	Time       string `json:"time"`
	Goroutines int    `json:"goroutines"`
	AllocKB    uint64 `json:"alloc_kb"`
}
func streamStats(w http.ResponseWriter, r *http.Request) {
	fl, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming not supported", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	log.Printf("[SSE] new telemetry client: %s", r.RemoteAddr)
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for {
		select {
		case <-r.Context().Done():
			log.Printf("[SSE] client %s left, cleaned up", r.RemoteAddr)
			return
		case <-tick.C:
			var mem runtime.MemStats
			runtime.ReadMemStats(&mem)

			s := stats{
				Time:       time.Now().Format(time.RFC3339),
				Goroutines: runtime.NumGoroutine(),
				AllocKB:    mem.Alloc / 1024,
			}
			b, _ := json.Marshal(s)

			fmt.Fprintf(w, "data: %s\n\n", b)
			fl.Flush()
		}
	}
}
func main() {
	fmt.Println("=== Realtime gateway (SSE & WebSockets) ===")

	hub := newHub()
	go hub.run()
	log.Println("[SERVER] ws hub is running")

	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/v1/metrics/stream", streamStats)
	mux.HandleFunc("GET /api/v1/ws", func(w http.ResponseWriter, r *http.Request) {
		serveWs(hub, w, r)
	})
	mux.Handle("/", http.FileServer(http.Dir("web")))

	log.Println("[SERVER] listening on :8080")
	log.Fatal(http.ListenAndServe(":8080", mux))
}