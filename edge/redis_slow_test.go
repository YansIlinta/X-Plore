package edge

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"os"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/YansIlinta/X-Plore/api"
	"github.com/YansIlinta/X-Plore/fanout"
)

type slowHistory struct {
	mu     sync.Mutex
	events []api.Event
}

func (h *slowHistory) Append(context.Context, api.AppendRequest) (api.AcceptResult, error) {
	panic("slow-consumer test does not append through Edge")
}
func (h *slowHistory) ReadHead(context.Context, string) (api.ReadHead, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return api.ReadHead{Room: "slow-room", ViewEpoch: 1, Accepted: uint64(len(h.events))}, nil
}
func (h *slowHistory) ReadRange(_ context.Context, req api.ReadRangeRequest) (api.ReadRangeResult, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	result := api.ReadRangeResult{UntilSeq: req.UntilSeq, NextCursor: api.Cursor{Room: req.Room, Seq: req.AfterSeq}}
	var used uint64
	for _, event := range h.events {
		if event.Seq <= req.AfterSeq || event.Seq > req.UntilSeq {
			continue
		}
		data, _ := json.Marshal(event)
		if used+uint64(len(data)) > req.MaxBytes {
			break
		}
		used += uint64(len(data))
		result.Events = append(result.Events, event)
		result.NextCursor.Seq = event.Seq
	}
	result.Complete = result.NextCursor.Seq == req.UntilSeq
	return result, nil
}

type slowOpenSignal struct {
	fanout.LiveTransport
	opened chan struct{}
	once   sync.Once
}

func (s *slowOpenSignal) Open(ctx context.Context, req fanout.OpenRequest) (fanout.Stream, error) {
	stream, err := s.LiveTransport.Open(ctx, req)
	if err == nil {
		s.once.Do(func() { close(s.opened) })
	}
	return stream, err
}

func TestRedisAndDirectSlowHubQueueReplay(t *testing.T) {
	for _, transport := range []string{"direct", "redis_pubsub"} {
		t.Run(transport, func(t *testing.T) {
			var live fanout.LiveTransport
			var publish func(api.Event)
			if transport == "direct" {
				memory := fanout.NewMemoryLiveTransport(8192, 4)
				httpServer := httptest.NewUnstartedServer(fanout.StreamHandler(memory))
				httpServer.EnableHTTP2 = true
				httpServer.StartTLS()
				defer httpServer.Close()
				live = fanout.NewHTTPTransport(httpServer.URL, httpServer.Client())
				publish = func(event api.Event) { memory.Publish(event, 1) }
			} else {
				addr := os.Getenv("XPLORE_REDIS_ADDR")
				if addr == "" {
					t.Skip("set XPLORE_REDIS_ADDR for real Redis slow-consumer integration")
				}
				redisLive, err := fanout.NewRedisTransport(fanout.RedisOptions{Addr: addr, Environment: fmt.Sprintf("slow-%d", time.Now().UnixNano()), Subchannels: 1})
				if err != nil {
					t.Fatal(err)
				}
				defer redisLive.Close()
				live = redisLive
				publish = func(event api.Event) {
					ctx, cancel := context.WithTimeout(context.Background(), time.Second)
					defer cancel()
					if err := redisLive.Publish(ctx, event); err != nil {
						t.Fatal(err)
					}
				}
			}
			signal := &slowOpenSignal{LiveTransport: live, opened: make(chan struct{})}
			history := &slowHistory{}
			s, err := New(Config{Target: fanout.Target{EdgeID: "slow-test", EdgeBoot: "boot"}, QueueBytes: 8192, SlowPolicy: "drop", BatchWindow: time.Millisecond, PollInterval: time.Hour}, history, signal)
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			makeConnection := func() *Connection {
				return &Connection{server: s, ctx: context.Background(), in: newBatchQueue(2048), out: newByteQueue(32768), control: newByteQueue(4096), subscriptions: map[string]*subscription{"slow-room": {seen: make(map[uint64][32]byte)}}}
			}
			slow, fast := makeConnection(), makeConnection()
			s.subscribe("slow-room", slow)
			s.subscribe("slow-room", fast)
			select {
			case <-signal.opened:
			case <-time.After(3 * time.Second):
				t.Fatal("stream did not open")
			}
			accepted := make([]api.Event, 0, 12)
			for seq := uint64(1); seq <= 12; seq++ {
				event := api.Event{Room: "slow-room", Seq: seq, PrevSeq: seq - 1, GroupID: "g", AcceptedIndex: seq, OwnerEpoch: 1, AcceptViewEpoch: 1, Key: api.BusinessKey{Room: "slow-room", UID: "u", Scope: "s", ClientMsgID: fmt.Sprint(seq)}, OriginalHash: "YQ==", PayloadHash: "Yg==", Body: []byte("canonical-body")}
				history.mu.Lock()
				history.events = append(history.events, event)
				history.mu.Unlock()
				accepted = append(accepted, event)
				publish(event)
				ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
				for fast.subscriptions["slow-room"].queued < seq {
					if b, ok := fast.in.pop(); ok {
						fast.deliver(b)
						continue
					}
					select {
					case <-fast.in.wake:
					case <-ctx.Done():
						cancel()
						t.Fatal("fast connection blocked behind slow queue")
					}
				}
				cancel()
			}
			slow.in.mu.Lock()
			buffered := len(slow.in.items)
			slow.in.mu.Unlock()
			if buffered == 0 || buffered >= len(accepted) {
				t.Fatalf("slow queue did not saturate: buffered=%d published=%d", buffered, len(accepted))
			}
			for {
				b, ok := slow.in.pop()
				if !ok {
					break
				}
				slow.deliver(b)
			}
			head, err := history.ReadHead(context.Background(), "slow-room")
			if err != nil {
				t.Fatal(err)
			}
			slow.deliver(batch{room: "slow-room", head: &head})
			replayCount := 0
			for _, c := range []*Connection{fast, slow} {
				var got []api.Event
				for {
					frame, ok := c.out.tryPop()
					if !ok {
						break
					}
					var message EventsMessage
					if err := json.Unmarshal(frame.data, &message); err != nil {
						t.Fatal(err)
					}
					if message.Mode == "REPLAY" {
						replayCount += len(message.Events)
					}
					got = append(got, message.Events...)
				}
				if !reflect.DeepEqual(got, accepted) {
					t.Fatalf("client events differ: got=%d want=%d", len(got), len(accepted))
				}
			}
			if replayCount == 0 {
				t.Fatal("slow consumer did not repair dropped queue frames")
			}
			t.Logf("transport=%s published=12 delivered=24 slow_queue_buffered=%d replayed=%d ordering_violations=0 duplicate_violations=0; real transport with in-memory history, deterministic connection queue stall", transport, buffered, replayCount)
		})
	}
}
