package main

import (
	"log"
	"net/http"
	"time"

	"github.com/gorilla/websocket"
)
const (
	writeWait = 10 * time.Second
	pongWait  = 60 * time.Second
	pingEvery = 30 * time.Second
)
var upg = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool { return true },
}
type Client struct {
	hub  *Hub
	conn *websocket.Conn
	send chan []byte
	room string
}
func (c *Client) readPump() {
	defer func() {
		c.hub.unreg <- c
		c.conn.Close()
	}()

	c.conn.SetReadDeadline(time.Now().Add(pongWait))
	c.conn.SetPongHandler(func(string) error {
		c.conn.SetReadDeadline(time.Now().Add(pongWait))
		log.Printf("[HEARTBEAT] pong from %s", c.conn.RemoteAddr())
		return nil
	})

	for {
		_, txt, err := c.conn.ReadMessage()
		if err != nil {
			break
		}
		c.hub.bcast <- Msg{
			Room: c.room,
			From: c.conn.RemoteAddr().String(),
			Text: string(txt),
		}
	}
}
func (c *Client) writePump() {
	tick := time.NewTicker(pingEvery)
	defer func() {
		tick.Stop()
		c.conn.Close()
	}()

	for {
		select {
		case msg, ok := <-c.send:
			c.conn.SetWriteDeadline(time.Now().Add(writeWait))
			if !ok {
				c.conn.WriteMessage(websocket.CloseMessage, []byte{})
				return
			}
			if err := c.conn.WriteMessage(websocket.TextMessage, msg); err != nil {
				return
			}

		case <-tick.C:
			c.conn.SetWriteDeadline(time.Now().Add(writeWait))
			if err := c.conn.WriteMessage(websocket.PingMessage, nil); err != nil {
				return
			}
			log.Printf("[HEARTBEAT] ping sent to %s", c.conn.RemoteAddr())
		}
	}
}
func serveWs(hub *Hub, w http.ResponseWriter, r *http.Request) {
	conn, err := upg.Upgrade(w, r, nil)
	if err != nil {
		log.Printf("upgrade failed: %v", err)
		return
	}

	room := r.URL.Query().Get("room")
	if room == "" {
		room = "general"
	}

	c := &Client{hub: hub, conn: conn, send: make(chan []byte, 256), room: room}
	hub.reg <- c
	log.Printf("[WS] new client in room [%s]: %s", room, conn.RemoteAddr())

	go c.writePump()
	c.readPump()
}