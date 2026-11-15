package edge

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/YansIlinta/X-Plore/api"
	"github.com/YansIlinta/X-Plore/fanout"
	"github.com/YansIlinta/X-Plore/room"
	"github.com/gorilla/websocket"
)

type Backend interface {
	Append(context.Context, api.AppendRequest) (api.AcceptResult, error)
	ReadHead(context.Context, string) (api.ReadHead, error)
	ReadRange(context.Context, api.ReadRangeRequest) (api.ReadRangeResult, error)
}
type Identity struct{ UID, Scope string }
type IndexConfig struct {
	Impl string `json:"impl"`
}

// Duration 字段在实验 JSON 中以纳秒表示；生产配置解析由运行层负责。
type Config struct {
	Target          fanout.Target                         `json:"target"`
	SendPath        string                                `json:"send_path"`
	Index           IndexConfig                           `json:"index"`
	Buckets         int                                   `json:"buckets"`
	QueueBytes      uint64                                `json:"queue_bytes"`
	SlowPolicy      string                                `json:"slow_policy"`
	BatchWindow     time.Duration                         `json:"batch_window"`
	PollInterval    time.Duration                         `json:"poll_interval"`
	WriteTimeout    time.Duration                         `json:"write_timeout"`
	Authenticate    func(*http.Request) (Identity, error) `json:"-"`
	CounterStore    room.CounterStore                     `json:"-"`
	CounterInterval time.Duration                         `json:"counter_interval"`
	OnlineTTL       time.Duration                         `json:"online_ttl"`
}

type Server struct {
	config          Config
	backend         Backend
	live            fanout.LiveTransport
	index           SubscriptionIndex
	ctx             context.Context
	cancel          context.CancelFunc
	mu              sync.Mutex
	rooms           map[string]*roomHub
	conns           map[*Connection]struct{}
	wg              sync.WaitGroup
	liveEvents      atomic.Uint64
	readFailures    atomic.Uint64
	counters        *room.CounterAggregator
	counterFailures atomic.Uint64
}

func New(c Config, backend Backend, live fanout.LiveTransport) (*Server, error) {
	if c.SendPath == "" {
		c.SendPath = "http_post"
	}
	if c.Index.Impl == "" {
		c.Index.Impl = "gomap"
	}
	if c.Buckets == 0 {
		c.Buckets = 32
	}
	if c.QueueBytes == 0 {
		c.QueueBytes = 1 << 20
	}
	if c.SlowPolicy == "" {
		c.SlowPolicy = "disconnect"
	}
	if c.BatchWindow == 0 {
		c.BatchWindow = 100 * time.Millisecond
	}
	if c.PollInterval == 0 {
		c.PollInterval = 2 * time.Second
	}
	if c.WriteTimeout == 0 {
		c.WriteTimeout = 5 * time.Second
	}
	if c.SendPath != "http_post" && c.SendPath != "ws" {
		return nil, fmt.Errorf("edge.send_path must be http_post or ws")
	}
	if c.Buckets < 1 || c.BatchWindow < 0 || c.PollInterval < 0 || c.WriteTimeout < 0 {
		return nil, fmt.Errorf("edge buckets and durations must be positive")
	}
	if c.SlowPolicy != "drop" && c.SlowPolicy != "disconnect" {
		return nil, fmt.Errorf("slow_policy must be drop or disconnect")
	}
	if c.Target.EdgeID == "" || c.Target.EdgeBoot == "" {
		return nil, fmt.Errorf("target edge ID and boot required")
	}
	if c.CounterStore != nil {
		if c.CounterInterval == 0 {
			c.CounterInterval = time.Second
		}
		if c.OnlineTTL == 0 {
			c.OnlineTTL = 5 * time.Second
		}
		if c.CounterInterval < 0 || c.OnlineTTL <= c.CounterInterval {
			return nil, fmt.Errorf("online TTL must exceed positive counter interval")
		}
	}
	index, err := NewSubscriptionIndex(c.Index.Impl, c.Buckets)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	s := &Server{config: c, backend: backend, live: live, index: index, ctx: ctx, cancel: cancel, rooms: make(map[string]*roomHub), conns: make(map[*Connection]struct{})}
	s.startCounters()
	return s, nil
}
func (s *Server) Close() error {
	s.cancel()
	s.mu.Lock()
	for c := range s.conns {
		c.stop()
	}
	s.mu.Unlock()
	s.wg.Wait()
	if s.counters != nil {
		ctx, cancel := context.WithTimeout(context.Background(), s.config.WriteTimeout)
		defer cancel()
		return s.counters.Flush(ctx)
	}
	return nil
}
func (s *Server) identity(r *http.Request) (Identity, error) {
	if s.config.Authenticate == nil {
		return Identity{UID: "0"}, nil
	}
	id, err := s.config.Authenticate(r)
	if err == nil && id.UID == "" {
		return Identity{}, fmt.Errorf("authenticated UID is empty")
	}
	return id, err
}
func (s *Server) append(ctx context.Context, id Identity, req api.AppendRequest) (api.AcceptResult, error) {
	if id.UID == "0" || id.Scope == "" || req.Key.UID != id.UID || req.Key.Scope != id.Scope {
		return api.AcceptResult{}, &api.StatusError{Code: api.CodeScopeExpired, Message: "business key does not match authenticated identity and scope"}
	}
	if req.Key.Room == "" || req.Key.ClientMsgID == "" {
		return api.AcceptResult{}, &api.StatusError{Code: api.CodeUnavailable, Message: "room and client_msg_id required"}
	}
	// 外部调用者不能提供一个与原始正文不符的规范正文或 owner 权限。
	req.Body = bytes.Clone(req.OriginalBody)
	req.OwnerEpoch = 0
	result, err := s.backend.Append(ctx, req)
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return api.AcceptResult{Code: api.CodeUnknown, Message: err.Error()}, nil
	}
	return result, err
}
func status(err error) *api.StatusError {
	var se *api.StatusError
	if errors.As(err, &se) {
		return se
	}
	return &api.StatusError{Code: api.CodeUnavailable, Message: err.Error()}
}
func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	// 响应已经开始后无法再更换状态；网络断开由 HTTP server 清理。
	if err := json.NewEncoder(w).Encode(v); err != nil {
		return
	}
}
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	id, err := s.identity(r)
	if err != nil {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	switch r.URL.Path {
	case "/send":
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		if s.config.SendPath != "http_post" {
			writeJSON(w, api.AcceptResult{Code: api.CodeUnsupported, Message: "HTTP sending disabled"})
			return
		}
		var req api.AppendRequest
		decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), s.config.WriteTimeout)
		defer cancel()
		result, err := s.append(ctx, id, req)
		if err != nil {
			e := status(err)
			result = api.AcceptResult{Code: e.Code, Message: e.Message}
		}
		writeJSON(w, result)
	case "/ws":
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		s.serveWS(w, r, id)
	default:
		http.NotFound(w, r)
	}
}
func (s *Server) serveWS(w http.ResponseWriter, r *http.Request, id Identity) {
	ws, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
	if err != nil {
		return
	}
	ctx, cancel := context.WithCancel(s.ctx)
	c := &Connection{UID: id.UID, identity: id, server: s, ws: ws, ctx: ctx, cancel: cancel, out: newByteQueue(s.config.QueueBytes), control: newByteQueue(min(s.config.QueueBytes, 64<<10)), in: newBatchQueue(s.config.QueueBytes), requests: make(chan Request, 16), subscriptions: make(map[string]*subscription)}
	s.mu.Lock()
	if s.ctx.Err() != nil {
		s.mu.Unlock()
		c.stop()
		return
	}
	s.conns[c] = struct{}{}
	s.wg.Add(1)
	s.mu.Unlock()
	go func() { defer s.wg.Done(); c.run() }()
}

// Stats 记录实际 live 交付与恢复性读失败，避免把纯 Replay 误报成直播链路。
type Stats struct {
	LiveEvents      uint64
	ReadFailures    uint64
	CounterFailures uint64
}

func (s *Server) Stats() Stats {
	return Stats{LiveEvents: s.liveEvents.Load(), ReadFailures: s.readFailures.Load(), CounterFailures: s.counterFailures.Load()}
}
func recoverable(err error) bool {
	code := status(err).Code
	return code == api.CodeUnknown || code == api.CodeNotLeader || code == api.CodeNotOwner || code == api.CodeUnavailable || code == api.CodeBusy
}
