package main

import (
	"encoding/json"
	"log"
)
type Msg struct {
	Room string `json:"room"`
	From string `json:"from"`
	Text string `json:"text"`
}
type Hub struct {
	clients map[*Client]bool
	bcast   chan Msg
	reg     chan *Client
	unreg   chan *Client
}
func newHub() *Hub {
	return &Hub{
		clients: make(map[*Client]bool),
		bcast:   make(chan Msg),
		reg:     make(chan *Client),
		unreg:   make(chan *Client),
	}
}
func (h *Hub) run() {
	for {
		select {
		case c := <-h.reg:
			h.clients[c] = true

		case c := <-h.unreg:
			if _, ok := h.clients[c]; ok {
				delete(h.clients, c)
				close(c.send)
			}

		case m := <-h.bcast:
			log.Printf("[HUB] [room: %s] got message: %q", m.Room, m.Text)
			data, _ := json.Marshal(m)
			n := 0
			for c := range h.clients {
				if c.room != m.Room {
					continue
				}
				select {
				case c.send <- data:
					n++
				default:
					close(c.send)
					delete(h.clients, c)
				}
			}
			log.Printf("[HUB] notified clients in [%s]: %d", m.Room, n)
		}
	}
}