package client

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"github.com/YansIlinta/X-Plore/api"
	"github.com/YansIlinta/X-Plore/edge"
	"github.com/gorilla/websocket"
)

// Client 是单调用者的可运行 WS 展示端。Next 返回一条待展示事件才推进 Cursor；
// ACK、join 回复、收到但尚未返回的批内后缀都不推进游标。
type Client struct {
	ws           *websocket.Conn
	tracker      *Tracker
	pending      []api.Event
	pendingBytes uint64
	LastMode     string
}

func Dial(ctx context.Context, url string, headers http.Header, cursor api.Cursor) (*Client, error) {
	ws, _, err := websocket.DefaultDialer.DialContext(ctx, url, headers)
	if err != nil {
		return nil, err
	}
	ws.SetReadLimit(1 << 20)
	c := &Client{ws: ws, tracker: NewCursor(cursor)}
	deadline, ok := ctx.Deadline()
	if !ok {
		deadline = time.Now().Add(10 * time.Second)
	}
	if err = ws.SetWriteDeadline(deadline); err == nil {
		err = ws.WriteJSON(edge.Request{Type: "join", RequestID: "join", Room: cursor.Room, AfterSeq: cursor.Seq})
	}
	if err != nil {
		_ = ws.Close()
		return nil, err
	}
	for {
		kind, err := c.read(ctx)
		if err != nil {
			_ = ws.Close()
			return nil, err
		}
		if kind == "joined" {
			return c, nil
		}
	}
}
func (c *Client) Cursor() api.Cursor { return c.tracker.Cursor() }
func (c *Client) Close() error       { return c.ws.Close() }
func (c *Client) read(ctx context.Context) (string, error) {
	deadline, _ := ctx.Deadline()
	if err := c.ws.SetReadDeadline(deadline); err != nil {
		return "", err
	}
	stop := context.AfterFunc(ctx, func() { _ = c.ws.Close() })
	defer stop()
	_, data, err := c.ws.ReadMessage()
	if err != nil {
		return "", err
	}
	var kind struct {
		Type string `json:"type"`
	}
	if err = json.Unmarshal(data, &kind); err != nil {
		return "", err
	}
	switch kind.Type {
	case "events":
		var fields map[string]json.RawMessage
		if err = json.Unmarshal(data, &fields); err != nil {
			return "", err
		}
		for _, name := range []string{"request_id", "mode", "events", "next_cursor", "until_seq", "complete", "pending"} {
			value, ok := fields[name]
			if !ok || string(value) == "null" {
				return "", fmt.Errorf("events: missing %s", name)
			}
		}
		var msg edge.EventsMessage
		if err = json.Unmarshal(data, &msg); err != nil {
			return "", err
		}
		if len(msg.Events) == 0 || msg.NextCursor.Room != c.Cursor().Room || msg.NextCursor.Seq != msg.Events[len(msg.Events)-1].Seq || msg.Complete != (msg.NextCursor.Seq == msg.UntilSeq) || msg.NextCursor.Seq > msg.UntilSeq || (msg.Mode != "LIVE" && msg.Mode != "REPLAY") {
			return "", &api.StatusError{Code: api.CodeNeedReplay, Message: "incomplete event batch or cursor"}
		}
		if c.pendingBytes+uint64(len(data)) > 1<<20 {
			return "", &api.StatusError{Code: api.CodeBusy, Message: "client pending byte budget exceeded"}
		}
		c.pending = append(c.pending, msg.Events...)
		c.pendingBytes += uint64(len(data))
		c.LastMode = msg.Mode
	case "error":
		var result edge.ResultMessage
		if err = json.Unmarshal(data, &result); err != nil {
			return "", err
		}
		return "", &api.StatusError{Code: result.Code, Message: result.Message}
	case "joined", "pong", "ack":
	default:
		return "", fmt.Errorf("unsupported server frame %q", kind.Type)
	}
	return kind.Type, nil
}
func (c *Client) Next(ctx context.Context) (api.Event, error) {
	for {
		if len(c.pending) > 0 {
			e := c.pending[0]
			c.pending[0] = api.Event{}
			c.pending = c.pending[1:]
			if len(c.pending) == 0 {
				c.pendingBytes = 0
			}
			display, err := c.tracker.Apply(e)
			if err != nil {
				return api.Event{}, err
			}
			if display {
				return e, nil
			}
			continue
		}
		if _, err := c.read(ctx); err != nil {
			return api.Event{}, err
		}
	}
}
