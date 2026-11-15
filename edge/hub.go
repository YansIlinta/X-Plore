package edge

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"sync"
	"time"

	"github.com/YansIlinta/X-Plore/api"
	"github.com/YansIlinta/X-Plore/fanout"
)

type batch struct {
	room    string
	events  []api.Event
	digests [][32]byte
	data    []byte
	head    *api.ReadHead
	err     error
}

func (b batch) size() uint64 { return uint64(len(b.data)) + 64 }

type batchQueue struct {
	mu        sync.Mutex
	max, used uint64
	items     []batch
	wake      chan struct{}
}

func newBatchQueue(max uint64) *batchQueue {
	return &batchQueue{max: max, wake: make(chan struct{}, 1)}
}
func (q *batchQueue) push(b batch) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if b.size() > q.max-q.used {
		return false
	}
	q.items = append(q.items, b)
	q.used += b.size()
	select {
	case q.wake <- struct{}{}:
	default:
	}
	return true
}
func (q *batchQueue) pop() (batch, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.items) == 0 {
		return batch{}, false
	}
	b := q.items[0]
	q.items[0] = batch{}
	q.items = q.items[1:]
	q.used -= b.size()
	return b, true
}

type roomHub struct {
	server *Server
	room   string
	refs   int
	ctx    context.Context
	cancel context.CancelFunc
}

func (s *Server) subscribe(room string, c *Connection) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.index.Add(room, c)
	h := s.rooms[room]
	if h == nil {
		ctx, cancel := context.WithCancel(s.ctx)
		h = &roomHub{server: s, room: room, ctx: ctx, cancel: cancel}
		s.rooms[room] = h
		s.wg.Add(1)
		go func() { defer s.wg.Done(); h.run() }()
	}
	h.refs++
	if s.counters != nil {
		s.counters.SetOnline(room, uint64(h.refs))
	}
}
func (s *Server) unsubscribe(room string, c *Connection) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.index.Remove(room, c)
	h := s.rooms[room]
	h.refs--
	if s.counters != nil {
		s.counters.SetOnline(room, uint64(h.refs))
	}
	if h.refs == 0 {
		h.cancel()
		delete(s.rooms, room)
	}
}
func (h *roomHub) broadcast(b batch) {
	// 名单快照后释放桶锁，慢连接不能把进出房阻塞在 Socket 写入上。
	for _, c := range h.server.index.Snapshot(h.room) {
		if !c.in.push(b) && h.server.config.SlowPolicy == "disconnect" {
			c.stop()
		}
	}
}
func (h *roomHub) run() {
	cfg := h.server.config
	poll := time.NewTicker(cfg.PollInterval)
	defer poll.Stop()
	flushTick := time.NewTicker(cfg.BatchWindow)
	defer flushTick.Stop()
	var pending []api.Event
	var encodedEvents []json.RawMessage
	var digests [][32]byte
	var pendingBytes uint64
	flush := func() {
		if len(pending) == 0 {
			return
		}
		events := pending
		rawEvents, batchDigests := encodedEvents, digests
		encodedEvents = nil
		digests = nil
		pending = nil
		pendingBytes = 0
		last := events[len(events)-1]
		wire := struct {
			Type       string            `json:"type"`
			RequestID  string            `json:"request_id"`
			Mode       string            `json:"mode"`
			Events     []json.RawMessage `json:"events"`
			NextCursor api.Cursor        `json:"next_cursor"`
			UntilSeq   uint64            `json:"until_seq,string"`
			Complete   bool              `json:"complete"`
			Pending    bool              `json:"pending"`
		}{"events", "live", "LIVE", rawEvents, api.Cursor{Room: h.room, Seq: last.Seq}, last.Seq, true, false}
		data, err := json.Marshal(wire)
		h.broadcast(batch{room: h.room, events: events, digests: batchDigests, data: data, err: err})
	}
	type received struct {
		d   fanout.Delivery
		err error
	}
	deliveries := make(chan received, 1)
	var stream fanout.Stream
	var streamCancel context.CancelFunc
	var receiverDone chan struct{}
	var view uint64
	stopStream := func() {
		if streamCancel != nil {
			streamCancel()
			_ = stream.Close()
			<-receiverDone
			stream = nil
			streamCancel = nil
		}
		// 取消代的未处理帧不跨到新代；已提交正文由固定水位 Replay 恢复。
		select {
		case <-deliveries:
		default:
		}
	}
	defer stopStream()
	refresh := func() {
		ctx, cancel := context.WithTimeout(h.ctx, cfg.WriteTimeout)
		head, err := h.server.backend.ReadHead(ctx, h.room)
		cancel()
		if err != nil {
			h.server.readFailures.Add(1)
			// 周期本身就是订阅恢复边界；暂时失去读权限时保留连接与完整游标。
			if !recoverable(err) {
				h.broadcast(batch{room: h.room, err: err})
			}
			return
		}
		h.broadcast(batch{room: h.room, head: &head})
		if stream != nil && view == head.ViewEpoch {
			return
		}
		stopStream()
		if h.server.live == nil || head.ViewEpoch == 0 {
			return
		}
		liveCtx, liveCancel := context.WithCancel(h.ctx)
		// Open 与生命周期共用 context；传输实现的连接超时由 HTTP client 配置。
		openTimer := time.AfterFunc(cfg.WriteTimeout, liveCancel)
		opened, err := h.server.live.Open(liveCtx, fanout.OpenRequest{Room: h.room, ViewEpoch: head.ViewEpoch, Targets: []fanout.Target{cfg.Target}, Cursor: head.Accepted, CreditBytes: cfg.QueueBytes})
		openTimer.Stop()
		if err != nil {
			liveCancel()
			return
		}
		stream = opened
		streamCancel = liveCancel
		view = head.ViewEpoch
		receiverDone = make(chan struct{})
		go func(st fanout.Stream, ctx context.Context, done chan struct{}) {
			defer close(done)
			for {
				d, err := st.Recv(ctx)
				select {
				case deliveries <- received{d, err}:
				case <-ctx.Done():
					return
				}
				if err != nil {
					return
				}
			}
		}(stream, liveCtx, receiverDone)
	}
	refresh()
	for {
		select {
		case <-h.ctx.Done():
			return
		case <-poll.C:
			flush()
			refresh()
		case <-flushTick.C:
			flush()
		case item := <-deliveries:
			if item.err != nil {
				flush()
				stopStream()
				continue
			}
			d := item.d
			if d.Event.Room != h.room {
				h.broadcast(batch{room: h.room, err: &api.StatusError{Code: api.CodeConflict, Message: "live event belongs to another room"}})
				stopStream()
				continue
			}
			size := fanout.DeliveryBytes(d)
			h.server.liveEvents.Add(1)
			encoded, err := json.Marshal(d.Event)
			if err != nil {
				h.broadcast(batch{room: h.room, err: err})
				stopStream()
				continue
			}
			encodedSize := uint64(len(encoded))
			if pendingBytes+encodedSize > cfg.QueueBytes/2 {
				flush()
			}
			pending = append(pending, d.Event)
			encodedEvents = append(encodedEvents, encoded)
			digests = append(digests, sha256.Sum256(encoded))
			pendingBytes += encodedSize
			if err := stream.Grant(size); err != nil {
				flush()
				stopStream()
			}
		}
	}
}
