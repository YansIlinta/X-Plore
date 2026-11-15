package edge_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/YansIlinta/X-Plore/api"
	"github.com/YansIlinta/X-Plore/edge"
	"github.com/YansIlinta/X-Plore/room"
)

func waitCounterSnapshot(t *testing.T, store room.CounterStore, want room.CounterSnapshot) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		got, err := store.Read(context.Background(), "r")
		if err != nil {
			t.Fatal(err)
		}
		if got == want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("counter snapshot got=%+v want=%+v", got, want)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestCountersFollowEdgeJoinLeaveAndLikes(t *testing.T) {
	store := room.NewMemoryCounterStore(time.Now)
	b := &backend{view: 1}
	httpServer, server := setup(t, b, nil, edge.Config{
		CounterStore: store, CounterInterval: 5 * time.Millisecond, OnlineTTL: 100 * time.Millisecond,
	})
	first := dial(t, httpServer, api.Cursor{Room: "r"})
	second := dial(t, httpServer, api.Cursor{Room: "r"})
	waitCounterSnapshot(t, store, room.CounterSnapshot{Online: 2})
	if err := server.AddLikes("r", 10); err != nil {
		t.Fatal(err)
	}
	waitCounterSnapshot(t, store, room.CounterSnapshot{Likes: 10, Online: 2})
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	waitCounterSnapshot(t, store, room.CounterSnapshot{Likes: 10, Online: 1})
	if err := second.Close(); err != nil {
		t.Fatal(err)
	}
	waitCounterSnapshot(t, store, room.CounterSnapshot{Likes: 10})
	if err := server.Close(); err != nil {
		t.Fatal(err)
	}
}

type failingCounterStore struct {
	room.CounterStore
	failed atomic.Bool
}

func (s *failingCounterStore) AddLikes(ctx context.Context, id string, n uint64) error {
	if s.failed.Load() {
		return errors.New("counter Redis unavailable")
	}
	return s.CounterStore.AddLikes(ctx, id, n)
}

func (s *failingCounterStore) SetOnline(ctx context.Context, id, boot string, n uint64, ttl time.Duration) error {
	if s.failed.Load() {
		return errors.New("counter Redis unavailable")
	}
	return s.CounterStore.SetOnline(ctx, id, boot, n, ttl)
}

func TestCounterFailureDoesNotStopEdgeDelivery(t *testing.T) {
	store := &failingCounterStore{CounterStore: room.NewMemoryCounterStore(time.Now)}
	store.failed.Store(true)
	b := &backend{view: 1}
	b.event(10)
	httpServer, server := setup(t, b, nil, edge.Config{
		CounterStore: store, CounterInterval: 5 * time.Millisecond, OnlineTTL: 100 * time.Millisecond,
	})
	c := dial(t, httpServer, api.Cursor{Room: "r"})
	next(t, c, 10)
	deadline := time.Now().Add(time.Second)
	for server.Stats().CounterFailures == 0 {
		if time.Now().After(deadline) {
			t.Fatal("counter failure not observable")
		}
		time.Sleep(5 * time.Millisecond)
	}
	b.event(1001)
	next(t, c, 1001)
	store.failed.Store(false)
	waitCounterSnapshot(t, store, room.CounterSnapshot{Online: 1})
}
