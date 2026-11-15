package fanout

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"github.com/YansIlinta/X-Plore/api"
	"io"
	"sync"
)

type OpenRequest struct {
	Room        string
	ViewEpoch   uint64
	Targets     []Target
	Cursor      uint64
	CreditBytes uint64
	Shard       string
	WorkerID    string
	WorkerBoot  string
}
type Delivery struct {
	Event     api.Event
	ViewEpoch uint64
	Targets   []Target
}

// LiveTransport 不承诺重放；Redis Pub/Sub 首个替换适配器采用 at-most-once。
// 缺口、断线或信用耗尽返回 NEED_REPLAY；静默尾帧由 Edge 查询 accepted 水位检测。
type LiveTransport interface {
	Open(context.Context, OpenRequest) (Stream, error)
}
type Stream interface {
	Recv(context.Context) (Delivery, error)
	Grant(uint64) error
	Close() error
}

// ResolvedStream 暴露已提交目标集合；HTTP握手与后续通道适配器共用。
type ResolvedStream interface {
	Stream
	Request() OpenRequest
}

// DeliveryBytes 是信用记账单位：完整JSON delivery，含正文base64开销。
func DeliveryBytes(d Delivery) uint64 {
	data, _ := json.Marshal(d)
	return uint64(len(data))
}

// RedisChannel 的 hash tag 同时包含环境、房间、分片，避免整个房间被强制固定同 slot。
// 相同 room/shard 的订阅都用 SSUBSCRIBE，广播发布用 SPUBLISH，不能消费组抢消息。
func RedisChannel(environment, room, shard string) string {
	encode := base64.RawURLEncoding.EncodeToString
	return fmt.Sprintf("xplore:{%s:%s:%s}:live", encode([]byte(environment)), encode([]byte(room)), encode([]byte(shard)))
}
func transportError(code api.Code, message string) error {
	return &api.StatusError{Code: code, Message: message}
}
func deliveryBytes(e api.Event, targets []Target) uint64 {
	return DeliveryBytes(Delivery{Event: e, Targets: targets})
}

// MemoryLiveTransport 是有界广播假实现，不提供网络、持久性或 Redis 连接。
type MemoryLiveTransport struct {
	mu               sync.Mutex
	queueBytes       uint64
	maxSubscriptions int
	streams          map[*memoryStream]struct{}
}
type memoryStream struct {
	owner                       *MemoryLiveTransport
	request                     OpenRequest
	credit, queuedBytes, cursor uint64
	queue                       []Delivery
	wake                        chan struct{}
	err                         error
	closed                      bool
	openContext                 context.Context
}

func NewMemoryLiveTransport(queueBytes uint64, maxSubscriptions int) *MemoryLiveTransport {
	return &MemoryLiveTransport{queueBytes: queueBytes, maxSubscriptions: maxSubscriptions, streams: map[*memoryStream]struct{}{}}
}
func (m *MemoryLiveTransport) Open(ctx context.Context, r OpenRequest) (Stream, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.streams) >= m.maxSubscriptions {
		return nil, transportError(api.CodeBusy, "subscription budget exceeded")
	}
	if r.CreditBytes == 0 || r.CreditBytes > m.queueBytes {
		return nil, transportError(api.CodeInvalidConfig, "credit must fit stream byte budget")
	}
	r.Targets = append([]Target(nil), r.Targets...)
	s := &memoryStream{owner: m, request: r, credit: r.CreditBytes, cursor: r.Cursor, wake: make(chan struct{}, 1), openContext: ctx}
	m.streams[s] = struct{}{}
	return s, nil
}
func (s *memoryStream) notify() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

// Publish 仅供测试注入已经提交的事件；每个独立订阅都得到一份，不模拟 consumer group。
func (m *MemoryLiveTransport) Publish(e api.Event, view uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for s := range m.streams {
		if s.request.Room != e.Room || s.request.ViewEpoch != view || s.err != nil {
			continue
		}
		if s.openContext.Err() != nil {
			s.closed = true
			delete(m.streams, s)
			s.notify()
			continue
		}
		size := DeliveryBytes(Delivery{Event: e, ViewEpoch: view, Targets: s.request.Targets})
		if e.PrevSeq != s.cursor || size > s.credit || size+s.queuedBytes > m.queueBytes {
			s.err = transportError(api.CodeNeedReplay, "live gap or bounded queue/credit exhausted")
			s.queue = nil
			s.queuedBytes = 0
			s.notify()
			continue
		}
		copyE := e
		copyE.Body = append([]byte(nil), e.Body...)
		s.queue = append(s.queue, Delivery{copyE, view, append([]Target(nil), s.request.Targets...)})
		s.credit -= size
		s.queuedBytes += size
		s.cursor = e.Seq
		s.notify()
	}
}
func (s *memoryStream) Recv(ctx context.Context) (Delivery, error) {
	for {
		if err := ctx.Err(); err != nil {
			return Delivery{}, err
		}
		if err := s.openContext.Err(); err != nil {
			return Delivery{}, err
		}
		s.owner.mu.Lock()
		if s.closed {
			s.owner.mu.Unlock()
			return Delivery{}, io.EOF
		}
		if s.err != nil {
			err := s.err
			s.owner.mu.Unlock()
			return Delivery{}, err
		}
		if len(s.queue) > 0 {
			d := s.queue[0]
			s.queue[0] = Delivery{}
			s.queue = s.queue[1:]
			s.queuedBytes -= DeliveryBytes(d)
			s.owner.mu.Unlock()
			return d, nil
		}
		s.owner.mu.Unlock()
		select {
		case <-ctx.Done():
			return Delivery{}, ctx.Err()
		case <-s.openContext.Done():
			return Delivery{}, s.openContext.Err()
		case <-s.wake:
		}
	}
}
func (s *memoryStream) Grant(n uint64) error {
	s.owner.mu.Lock()
	defer s.owner.mu.Unlock()
	if s.closed {
		return io.EOF
	}
	if s.err != nil {
		return s.err
	}
	if n > s.owner.queueBytes-s.credit-s.queuedBytes {
		return transportError(api.CodeInvalidConfig, "credit exceeds stream budget")
	}
	s.credit += n
	return nil
}
func (s *memoryStream) Close() error {
	s.owner.mu.Lock()
	defer s.owner.mu.Unlock()
	s.closed = true
	s.queue = nil
	s.queuedBytes = 0
	delete(s.owner.streams, s)
	s.notify()
	return nil
}

var _ LiveTransport = (*MemoryLiveTransport)(nil)
var _ Stream = (*memoryStream)(nil)
