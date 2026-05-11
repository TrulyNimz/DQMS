package conn

import (
	"time"

	"github.com/gorilla/websocket"
)

const (
	writeWait  = 10 * time.Second
	pingPeriod = 25 * time.Second
	pongWait   = 60 * time.Second
	maxMsgSize = 4096
)

type Conn struct {
	ws     *websocket.Conn
	send   chan []byte
	closed bool
}

func New(ws *websocket.Conn) *Conn {
	return &Conn{ws: ws, send: make(chan []byte, 256)}
}

func (c *Conn) Send(msg []byte) error {
	if c.closed {
		return nil
	}
	select {
	case c.send <- msg:
	default:
		// drop if buffer full — client too slow
	}
	return nil
}

// WritePump pumps messages from the send channel to the WebSocket connection.
func (c *Conn) WritePump() {
	ticker := time.NewTicker(pingPeriod)
	defer func() {
		ticker.Stop()
		c.ws.Close()
		c.closed = true
	}()

	for {
		select {
		case msg, ok := <-c.send:
			c.ws.SetWriteDeadline(time.Now().Add(writeWait))
			if !ok {
				c.ws.WriteMessage(websocket.CloseMessage, []byte{})
				return
			}
			if err := c.ws.WriteMessage(websocket.TextMessage, msg); err != nil {
				return
			}
		case <-ticker.C:
			c.ws.SetWriteDeadline(time.Now().Add(writeWait))
			if err := c.ws.WriteMessage(websocket.PingMessage, nil); err != nil {
				return
			}
		}
	}
}

// ReadPump reads from the WebSocket until connection closes.
func (c *Conn) ReadPump(onClose func()) {
	defer onClose()
	c.ws.SetReadLimit(maxMsgSize)
	c.ws.SetReadDeadline(time.Now().Add(pongWait))
	c.ws.SetPongHandler(func(string) error {
		c.ws.SetReadDeadline(time.Now().Add(pongWait))
		return nil
	})
	for {
		if _, _, err := c.ws.ReadMessage(); err != nil {
			break
		}
	}
}
