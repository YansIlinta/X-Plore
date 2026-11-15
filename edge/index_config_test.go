package edge

import (
	"context"
	"testing"
	"time"

	"github.com/YansIlinta/X-Plore/api"
	"github.com/YansIlinta/X-Plore/fanout"
)

type indexConfigBackend struct{}

func (indexConfigBackend) Append(context.Context, api.AppendRequest) (api.AcceptResult, error) {
	return api.AcceptResult{Code: api.CodeAccepted}, nil
}
func (indexConfigBackend) ReadHead(_ context.Context, room string) (api.ReadHead, error) {
	return api.ReadHead{Room: room}, nil
}
func (indexConfigBackend) ReadRange(context.Context, api.ReadRangeRequest) (api.ReadRangeResult, error) {
	return api.ReadRangeResult{}, nil
}

func TestServerIndexSelectionAndRoomBroadcast(t *testing.T) {
	for _, impl := range []string{"", "gomap", "hotring"} {
		t.Run("impl="+impl, func(t *testing.T) {
			cfg := Config{Target: fanout.Target{EdgeID: "edge", EdgeBoot: "boot"}, Index: IndexConfig{Impl: impl}, PollInterval: time.Hour}
			s, err := New(cfg, indexConfigBackend{}, nil)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = s.Close() })
			_, isMap := s.index.(*mapIndex)
			_, isHotRing := s.index.(*hotRingIndex)
			if isMap != (impl != "hotring") || isHotRing != (impl == "hotring") {
				t.Fatalf("index.impl=%q selected %T", impl, s.index)
			}
			if s.config.Buckets != 32 {
				t.Fatal("default bucket count changed")
			}
			if impl == "" && s.config.Index.Impl != "gomap" {
				t.Fatal("empty index selector did not default to gomap")
			}
			a := &Connection{UID: "same-user", in: newBatchQueue(1 << 20)}
			b := &Connection{UID: "same-user", in: newBatchQueue(1 << 20)}
			s.subscribe("room", a)
			s.subscribe("room", b)
			s.mu.Lock()
			hub := s.rooms["room"]
			s.mu.Unlock()
			hub.broadcast(batch{room: "room", data: []byte("first")})
			assertIndexBroadcast(t, a, "first")
			assertIndexBroadcast(t, b, "first")
			s.unsubscribe("room", a)
			members := s.index.Snapshot("room")
			if len(members) != 1 || members[0] != b || len(s.index.Rooms(a)) != 0 {
				t.Fatal("leave did not remove only the departing connection")
			}
			hub.broadcast(batch{room: "room", data: []byte("second")})
			assertIndexBroadcast(t, b, "second")
			for item, ok := a.in.pop(); ok; item, ok = a.in.pop() {
				if string(item.data) == "second" {
					t.Fatal("departed connection still received room broadcast")
				}
			}
			s.unsubscribe("room", b)
			if len(s.index.Snapshot("room")) != 0 || len(s.index.Rooms(b)) != 0 {
				t.Fatal("last leave leaked subscription")
			}
		})
	}
}

func assertIndexBroadcast(t *testing.T, c *Connection, want string) {
	t.Helper()
	for item, ok := c.in.pop(); ok; item, ok = c.in.pop() {
		if string(item.data) == want {
			return
		}
	}
	t.Fatalf("connection did not receive %q", want)
}

func TestServerRejectsUnknownIndex(t *testing.T) {
	_, err := New(Config{Target: fanout.Target{EdgeID: "edge", EdgeBoot: "boot"}, Index: IndexConfig{Impl: "unknown"}}, indexConfigBackend{}, nil)
	if err == nil {
		t.Fatal("unknown index selector accepted")
	}
}
