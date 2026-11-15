package fanout

import (
	"context"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"io"
	"strconv"
	"sync"
	"time"

	"github.com/YansIlinta/X-Plore/api"
	"github.com/redis/go-redis/v9"
)

type RedisOptions struct {
	Addr        string `json:"addr"`
	Environment string `json:"environment"`
	Sharded     bool   `json:"sharded"`
	Subchannels int    `json:"subchannels"`
}

type RedisTransport struct {
	options RedisOptions
	client  *redis.Client
	mu      sync.Mutex
	streams map[*redisStream]struct{}
	closed  bool
}

func NewRedisTransport(options RedisOptions) (*RedisTransport, error) {
	if options.Subchannels == 0 {
		options.Subchannels = 1
	}
	if options.Addr == "" || options.Environment == "" || options.Subchannels < 1 {
		return nil, transportError(api.CodeInvalidConfig, "Redis address, environment and positive subchannels required")
	}
	client := redis.NewClient(&redis.Options{Addr: options.Addr, MaxRetries: -1, DialTimeout: 3 * time.Second, ReadTimeout: 3 * time.Second, WriteTimeout: 3 * time.Second, ContextTimeoutEnabled: true})
	return &RedisTransport{options: options, client: client, streams: make(map[*redisStream]struct{})}, nil
}

// Channel 按稳定 Edge/lane 分组；boot 变更仍由 committed view 验证，不改变物理分组。
func (t *RedisTransport) Channel(room string, target Target) string {
	hash := fnv.New64a()
	_, _ = fmt.Fprintf(hash, "%s\x00%d", target.EdgeID, target.Lane)
	group := hash.Sum64() % uint64(t.options.Subchannels)
	return RedisChannel(t.options.Environment, room, strconv.FormatUint(group, 10))
}

// Publish 的输入必须来自已提交 FSM；每个分组都收到正文，SSUBSCRIBE 不是竞争消费。
func (t *RedisTransport) Publish(ctx context.Context, event api.Event) error {
	body, err := json.Marshal(event)
	if err != nil {
		return err
	}
	for group := 0; group < t.options.Subchannels; group++ {
		channel := RedisChannel(t.options.Environment, event.Room, strconv.Itoa(group))
		if t.options.Sharded {
			err = t.client.SPublish(ctx, channel, body).Err()
		} else {
			err = t.client.Publish(ctx, channel, body).Err()
		}
		if err != nil {
			return fmt.Errorf("redis publish: %w", err)
		}
	}
	return nil
}

type redisStream struct {
	owner     *RedisTransport
	pubsub    *redis.PubSub
	request   OpenRequest
	ctx       context.Context
	cancel    context.CancelFunc
	closeOnce sync.Once
	mu        sync.Mutex
	cursor    uint64
	credit    uint64
	closed    bool
	err       error
}

func (t *RedisTransport) Open(ctx context.Context, request OpenRequest) (Stream, error) {
	if request.Room == "" || request.CreditBytes == 0 || len(request.Targets) != 1 {
		return nil, transportError(api.CodeInvalidConfig, "Redis stream requires room, credit and one Edge target")
	}
	streamCtx, cancel := context.WithCancel(ctx)
	channel := t.Channel(request.Room, request.Targets[0])
	pubsub := t.client.Subscribe(streamCtx)
	s := &redisStream{owner: t, pubsub: pubsub, request: request, ctx: streamCtx, cancel: cancel, cursor: request.Cursor, credit: request.CreditBytes}
	s.request.Targets = append([]Target(nil), request.Targets...)
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		cancel()
		_ = pubsub.Close()
		return nil, io.EOF
	}
	t.streams[s] = struct{}{}
	t.mu.Unlock()
	// go-redis Receive 不响应 context 的阻塞读；关闭专属订阅连接唤醒它。
	context.AfterFunc(streamCtx, func() { _ = s.Close() })
	var err error
	if t.options.Sharded {
		err = pubsub.SSubscribe(streamCtx, channel)
	} else {
		err = pubsub.Subscribe(streamCtx, channel)
	}
	if err == nil {
		var response any
		response, err = pubsub.ReceiveTimeout(streamCtx, 3*time.Second)
		if err == nil {
			ack, ok := response.(*redis.Subscription)
			if !ok || ack.Channel != channel {
				err = fmt.Errorf("missing Redis subscription acknowledgement")
			}
		}
	}
	if err != nil {
		_ = s.Close()
		return nil, transportError(api.CodeNeedReplay, "redis subscribe: "+err.Error())
	}
	return s, nil
}

func (s *redisStream) Request() OpenRequest {
	r := s.request
	r.Targets = append([]Target(nil), r.Targets...)
	return r
}

func (s *redisStream) fail(err error) (Delivery, error) {
	s.mu.Lock()
	s.err = err
	s.mu.Unlock()
	_ = s.Close()
	return Delivery{}, err
}

func (s *redisStream) Recv(ctx context.Context) (Delivery, error) {
	stop := context.AfterFunc(ctx, func() { _ = s.Close() })
	defer stop()
	for {
		if err := ctx.Err(); err != nil {
			return Delivery{}, err
		}
		if err := s.ctx.Err(); err != nil {
			return Delivery{}, err
		}
		// Channel 的后台重订阅会隐藏缺口；低层 Receive 首次错误即结束本代。
		message, err := s.pubsub.Receive(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return Delivery{}, ctx.Err()
			}
			if s.ctx.Err() != nil {
				return Delivery{}, s.ctx.Err()
			}
			return s.fail(transportError(api.CodeNeedReplay, "redis receive: "+err.Error()))
		}
		msg, ok := message.(*redis.Message)
		if !ok {
			return s.fail(transportError(api.CodeNeedReplay, "Redis subscription generation changed"))
		}
		var event api.Event
		if err := json.Unmarshal([]byte(msg.Payload), &event); err != nil {
			return s.fail(transportError(api.CodeNeedReplay, "invalid Redis event: "+err.Error()))
		}
		if event.Room != s.request.Room {
			return s.fail(transportError(api.CodeNeedReplay, "Redis event belongs to another room"))
		}
		if event.AcceptViewEpoch > s.request.ViewEpoch {
			return s.fail(transportError(api.CodeViewChanged, "Redis event belongs to newer view"))
		}
		if event.AcceptViewEpoch < s.request.ViewEpoch {
			continue
		}
		delivery := Delivery{Event: event, ViewEpoch: s.request.ViewEpoch, Targets: s.request.Targets}
		size := DeliveryBytes(delivery)
		s.mu.Lock()
		// leader 交接可能重复发布已提交前缀；它不应倒退游标或消耗信用。
		if event.Seq <= s.cursor {
			s.mu.Unlock()
			continue
		}
		if event.PrevSeq != s.cursor || size > s.credit {
			s.mu.Unlock()
			return s.fail(transportError(api.CodeNeedReplay, "Redis live gap or credit exhausted"))
		}
		s.cursor = event.Seq
		s.credit -= size
		s.mu.Unlock()
		return delivery, nil
	}
}

func (s *redisStream) Grant(n uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return s.err
	}
	if s.closed {
		return io.EOF
	}
	if n > s.request.CreditBytes-s.credit {
		return transportError(api.CodeInvalidConfig, "credit exceeds Redis stream budget")
	}
	s.credit += n
	return nil
}

func (s *redisStream) Close() error {
	var err error
	s.closeOnce.Do(func() {
		s.mu.Lock()
		s.closed = true
		s.mu.Unlock()
		s.cancel()
		err = s.pubsub.Close()
		s.owner.mu.Lock()
		delete(s.owner.streams, s)
		s.owner.mu.Unlock()
	})
	return err
}

func (t *RedisTransport) Close() error {
	t.mu.Lock()
	t.closed = true
	streams := make([]*redisStream, 0, len(t.streams))
	for s := range t.streams {
		streams = append(streams, s)
	}
	t.mu.Unlock()
	for _, s := range streams {
		_ = s.Close()
	}
	return t.client.Close()
}

var _ LiveTransport = (*RedisTransport)(nil)
var _ ResolvedStream = (*redisStream)(nil)
