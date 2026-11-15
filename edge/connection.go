package edge

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"sync"
	"time"

	"github.com/YansIlinta/X-Plore/api"
	"github.com/gorilla/websocket"
)

type subscription struct {
	// queued 只表示已进入单写者队列；真正 displayed 游标由客户端维护并在重连时提交。
	queued    uint64
	requestID string
	seen      map[uint64][32]byte
	order     []uint64
}

// Connection 对象是订阅集合的成员；同 UID 的不同连接不会互相覆盖。
type Connection struct {
	UID           string
	identity      Identity
	server        *Server
	ws            *websocket.Conn
	ctx           context.Context
	cancel        context.CancelFunc
	stopOnce      sync.Once
	out           *byteQueue
	control       *byteQueue
	in            *batchQueue
	requests      chan Request
	subscriptions map[string]*subscription
}

func (c *Connection) stop() { c.stopOnce.Do(func() { c.cancel(); _ = c.ws.Close() }) }
func (c *Connection) run() {
	var workers sync.WaitGroup
	workers.Add(2)
	go func() { defer workers.Done(); c.writeLoop() }()
	go func() { defer workers.Done(); c.readLoop() }()
	defer func() {
		c.stop()
		workers.Wait()
		for room := range c.subscriptions {
			c.server.unsubscribe(room, c)
		}
		c.server.mu.Lock()
		delete(c.server.conns, c)
		c.server.mu.Unlock()
	}()
	heartbeat := time.NewTicker(30 * time.Second)
	defer heartbeat.Stop()
	for {
		select {
		case <-heartbeat.C:
			if !c.control.pushFrame(websocket.PingMessage, nil) {
				c.stop()
			}
		case <-c.ctx.Done():
			return
		case req := <-c.requests:
			c.request(req)
		case <-c.in.wake:
			// 每轮至多一批，让一条连接的命令/leave 不被连续直播饿死。
			b, ok := c.in.pop()
			if ok {
				c.deliver(b)
			}
			c.in.mu.Lock()
			remaining := len(c.in.items) > 0
			c.in.mu.Unlock()
			if remaining {
				select {
				case c.in.wake <- struct{}{}:
				default:
				}
			}
		}
	}
}
func (c *Connection) readLoop() {
	defer c.stop()
	c.ws.SetReadLimit(1 << 20)
	// gorilla 默认 ping handler 会在读协程写 pong；改成入队让所有写入留在单 writer。
	c.ws.SetPingHandler(func(data string) error {
		if !c.control.pushFrame(websocket.PongMessage, []byte(data)) {
			c.stop()
			return context.Canceled
		}
		return nil
	})
	_ = c.ws.SetReadDeadline(time.Now().Add(90 * time.Second))
	c.ws.SetPongHandler(func(string) error { return c.ws.SetReadDeadline(time.Now().Add(90 * time.Second)) })
	c.ws.SetCloseHandler(func(int, string) error { c.cancel(); return nil })
	for {
		var req Request
		if err := c.ws.ReadJSON(&req); err != nil {
			return
		}
		select {
		case c.requests <- req:
		case <-c.ctx.Done():
			return
		}
	}
}
func (c *Connection) writeLoop() {
	defer c.stop()
	controls := 0
	for {
		var frame outbound
		var ok bool
		if controls < 8 {
			frame, ok = c.control.tryPop()
			if ok {
				controls++
			}
		}
		if !ok {
			frame, ok = c.out.tryPop()
			if ok {
				controls = 0
			}
		}
		if !ok {
			frame, ok = c.control.tryPop()
			if ok {
				controls = 1
			}
		}
		if !ok {
			select {
			case <-c.ctx.Done():
				return
			case <-c.control.wake:
			case <-c.out.wake:
			}
			continue
		}
		if err := c.ws.SetWriteDeadline(time.Now().Add(c.server.config.WriteTimeout)); err != nil {
			return
		}
		if err := c.ws.WriteMessage(frame.kind, frame.data); err != nil {
			return
		}
	}
}
func (c *Connection) enqueue(data []byte) bool {
	if c.out.push(data) {
		return true
	}
	if c.server.config.SlowPolicy == "disconnect" || uint64(len(data)) > c.server.config.QueueBytes {
		c.stop()
	}
	return false
}
func (c *Connection) send(v any) bool {
	data, err := json.Marshal(v)
	if err != nil {
		c.stop()
		return false
	}
	if _, events := v.(EventsMessage); events {
		return c.enqueue(data)
	}
	if !c.control.push(data) {
		c.stop()
		return false
	}
	return true
}
func (c *Connection) fail(requestID string, err error) {
	e := status(err)
	c.send(ResultMessage{Type: "error", RequestID: requestID, Code: e.Code, Message: e.Message})
}
func (c *Connection) request(req Request) {
	if req.RequestID == "" {
		c.fail("request", &api.StatusError{Code: api.CodeUnavailable, Message: "request_id required"})
		return
	}
	switch req.Type {
	case "join":
		if req.Room == "" {
			c.fail(req.RequestID, &api.StatusError{Code: api.CodeUnavailable, Message: "room required"})
			return
		}
		if _, exists := c.subscriptions[req.Room]; exists {
			c.fail(req.RequestID, &api.StatusError{Code: api.CodeUnavailable, Message: "leave before rejoining room"})
			return
		}
		sub := &subscription{queued: req.AfterSeq, requestID: req.RequestID, seen: make(map[uint64][32]byte)}
		c.subscriptions[req.Room] = sub
		// 必须先登记入有界 buffer，再固定权威边界；期间到达的 live 稍后按 prev 合并。
		c.server.subscribe(req.Room, c)
		ctx, cancel := context.WithTimeout(c.ctx, c.server.config.WriteTimeout)
		head, err := c.server.backend.ReadHead(ctx, req.Room)
		cancel()
		if err == nil {
			err = c.replay(req.Room, sub, head.Accepted)
		}
		if err != nil {
			c.fail(req.RequestID, err)
			c.server.unsubscribe(req.Room, c)
			delete(c.subscriptions, req.Room)
			return
		}
		c.send(ResultMessage{Type: "joined", RequestID: req.RequestID, Code: api.CodeOK})
	case "leave":
		if _, ok := c.subscriptions[req.Room]; ok {
			c.server.unsubscribe(req.Room, c)
			delete(c.subscriptions, req.Room)
		}
		c.send(ResultMessage{Type: "left", RequestID: req.RequestID, Code: api.CodeOK})
	case "append":
		if c.server.config.SendPath != "ws" {
			c.fail(req.RequestID, &api.StatusError{Code: api.CodeUnsupported, Message: "use HTTP POST /send"})
			return
		}
		ctx, cancel := context.WithTimeout(c.ctx, c.server.config.WriteTimeout)
		result, err := c.server.append(ctx, c.identity, api.AppendRequest{Key: req.Key, OriginalBody: req.OriginalBody, OffsetMS: req.OffsetMS})
		cancel()
		if err != nil {
			c.fail(req.RequestID, err)
			return
		}
		kind := "error"
		if result.Code == api.CodeAccepted {
			kind = "ack"
		}
		c.send(ResultMessage{Type: kind, RequestID: req.RequestID, Code: result.Code, Message: result.Message, Event: result.Event})
	case "ping":
		c.send(ResultMessage{Type: "pong", RequestID: req.RequestID, Code: api.CodeOK})
	default:
		c.fail(req.RequestID, &api.StatusError{Code: api.CodeUnsupported, Message: "unsupported WS request"})
	}
}
func (c *Connection) replay(room string, sub *subscription, until uint64) error {
	if sub.queued > until {
		return &api.StatusError{Code: api.CodeNeedReplay, Message: "cursor exceeds committed head"}
	}
	for sub.queued < until {
		maxBytes := c.server.config.QueueBytes / 2
		if maxBytes > 1<<20 {
			maxBytes = 1 << 20
		}
		ctx, cancel := context.WithTimeout(c.ctx, c.server.config.WriteTimeout)
		result, err := c.server.backend.ReadRange(ctx, api.ReadRangeRequest{Room: room, AfterSeq: sub.queued, UntilSeq: until, MaxBytes: maxBytes})
		cancel()
		if err != nil {
			return err
		}
		if result.UntilSeq != until || result.NextCursor.Room != room {
			return &api.StatusError{Code: api.CodeConflict, Message: "Replay changed fixed boundary or room"}
		}
		seq := sub.queued
		for _, event := range result.Events {
			if event.Room != room || event.PrevSeq != seq || event.Seq <= seq {
				return &api.StatusError{Code: api.CodeConflict, Message: "Replay is not a canonical prev chain"}
			}
			seq = event.Seq
		}
		if seq == sub.queued || seq != result.NextCursor.Seq || seq > until || result.Complete != (seq == until) {
			return &api.StatusError{Code: api.CodeNeedReplay, Message: "Replay did not return a complete chain page"}
		}
		wire := EventsMessage{Type: "events", RequestID: sub.requestID, Mode: "REPLAY", Events: result.Events, NextCursor: result.NextCursor, UntilSeq: until, Complete: result.Complete, Pending: result.Pending}
		if !c.send(wire) {
			return errQueueFull
		}
		sub.remember(result.Events)
		sub.queued = seq
	}
	return nil
}
func (c *Connection) deliver(b batch) {
	sub := c.subscriptions[b.room]
	if sub == nil {
		return
	}
	if b.err != nil {
		c.fail(sub.requestID, b.err)
		return
	}
	if b.head != nil {
		if b.head.Accepted <= sub.queued {
			return
		}
		if err := c.replay(b.room, sub, b.head.Accepted); err != nil && !errors.Is(err, errQueueFull) {
			if recoverable(err) {
				c.server.readFailures.Add(1)
				return
			}
			c.fail(sub.requestID, err)
		}
		return
	}
	if len(b.events) == 0 {
		return
	}
	// 新路径抢先到达、丢帧或缓冲溢出都从相同已提交正文补齐，不等待整数 seq+1。
	first, last := b.events[0], b.events[len(b.events)-1]
	for i, event := range b.events {
		if old, ok := sub.seen[event.Seq]; ok && old != b.digests[i] {
			c.fail(sub.requestID, &api.StatusError{Code: api.CodeConflict, Message: "different canonical event at same seq"})
			return
		}
	}
	if last.Seq <= sub.queued {
		return
	}
	if first.PrevSeq != sub.queued {
		if err := c.replay(b.room, sub, last.Seq); err != nil && !errors.Is(err, errQueueFull) {
			if recoverable(err) {
				c.server.readFailures.Add(1)
				return
			}
			c.fail(sub.requestID, err)
		}
		return
	}
	seq := sub.queued
	for _, event := range b.events {
		if event.PrevSeq != seq || event.Seq <= seq {
			c.fail(sub.requestID, &api.StatusError{Code: api.CodeConflict, Message: "live batch is not a prev chain"})
			return
		}
		seq = event.Seq
	}
	if c.enqueue(b.data) {
		sub.rememberDigests(b.events, b.digests)
		sub.queued = last.Seq
	}
}

func eventDigest(e api.Event) [32]byte { data, _ := json.Marshal(e); return sha256.Sum256(data) }
func (s *subscription) remember(events []api.Event) {
	digests := make([][32]byte, len(events))
	for i, e := range events {
		digests[i] = eventDigest(e)
	}
	s.rememberDigests(events, digests)
}
func (s *subscription) rememberDigests(events []api.Event, digests [][32]byte) {
	for i, e := range events {
		s.seen[e.Seq] = digests[i]
		s.order = append(s.order, e.Seq)
		if len(s.order) > 4096 {
			delete(s.seen, s.order[0])
			s.order = s.order[1:]
		}
	}
}

var errQueueFull = &api.StatusError{Code: api.CodeNeedReplay, Message: "send queue full before fixed Replay boundary"}
