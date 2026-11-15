package room

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

type countingCounterStore struct {
	CounterStore
	mu          sync.Mutex
	likeCalls   int
	onlineCalls int
	likeErr     error
	onlineErr   error
	updates     chan struct{}
}

func (s *countingCounterStore) AddLikes(ctx context.Context, room string, delta uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.likeCalls++
	if s.likeErr != nil {
		return s.likeErr
	}
	return s.CounterStore.AddLikes(ctx, room, delta)
}

func (s *countingCounterStore) SetOnline(ctx context.Context, room, boot string, n uint64, ttl time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.onlineCalls++
	if s.onlineErr != nil {
		return s.onlineErr
	}
	err := s.CounterStore.SetOnline(ctx, room, boot, n, ttl)
	if s.updates != nil {
		select {
		case s.updates <- struct{}{}:
		default:
		}
	}
	return err
}

func TestCounterAggregatorBatchHeartbeatAndLeave(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(100, 0)
	store := &countingCounterStore{CounterStore: NewMemoryCounterStore(func() time.Time { return now })}
	a := NewCounterAggregator(store, "edge/boot1", 3*time.Second)
	for range 100 {
		a.AddLikes("r", 2)
	}
	a.SetOnline("r", 4)
	before, err := store.Read(ctx, "r")
	if err != nil || before != (CounterSnapshot{}) {
		t.Fatalf("local aggregation wrote early: %+v %v", before, err)
	}
	if err = a.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	now = now.Add(2 * time.Second)
	if err = a.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	now = now.Add(2 * time.Second)
	got, err := store.Read(ctx, "r")
	if err != nil || got != (CounterSnapshot{Likes: 200, Online: 4}) || store.likeCalls != 1 || store.onlineCalls != 2 {
		t.Fatalf("batch/heartbeat: %+v likes=%d online=%d err=%v", got, store.likeCalls, store.onlineCalls, err)
	}
	a.SetOnline("r", 0)
	if err = a.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if err = a.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	got, err = store.Read(ctx, "r")
	if err != nil || got.Online != 0 || store.onlineCalls != 3 || len(a.online) != 0 {
		t.Fatalf("empty room still heartbeats: %+v calls=%d err=%v", got, store.onlineCalls, err)
	}
}

func TestCounterAggregatorAmbiguousLikesNotRetried(t *testing.T) {
	ctx := context.Background()
	lostReply := errors.New("Redis reply lost")
	store := &countingCounterStore{CounterStore: NewMemoryCounterStore(time.Now), likeErr: lostReply, onlineErr: lostReply}
	a := NewCounterAggregator(store, "edge/boot", time.Second)
	a.AddLikes("r", 7)
	a.SetOnline("r", 0)
	if err := a.Flush(ctx); !errors.Is(err, lostReply) {
		t.Fatalf("network error swallowed: %v", err)
	}
	store.likeErr, store.onlineErr = nil, nil
	if err := a.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if store.likeCalls != 1 || store.onlineCalls != 2 || len(a.online) != 0 {
		t.Fatalf("like retry or missing online recovery: likes=%d online=%d local=%v", store.likeCalls, store.onlineCalls, a.online)
	}
	a.AddLikes("r", 3)
	if err := a.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	got, err := store.Read(ctx, "r")
	if err != nil || got.Likes != 3 {
		t.Fatalf("failed delta returned to queue: %+v %v", got, err)
	}
}

func TestCounterAggregatorConcurrentLocalAdds(t *testing.T) {
	store := NewMemoryCounterStore(time.Now)
	a := NewCounterAggregator(store, "edge/boot", time.Second)
	var workers sync.WaitGroup
	for range 8 {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for range 1000 {
				a.AddLikes("r", 1)
			}
		}()
	}
	workers.Wait()
	if err := a.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	got, err := store.Read(context.Background(), "r")
	if err != nil || got.Likes != 8000 {
		t.Fatalf("lost local increments: %+v %v", got, err)
	}
}

func TestCounterAggregatorPeriodicFlushAndCancellation(t *testing.T) {
	store := &countingCounterStore{CounterStore: NewMemoryCounterStore(time.Now), updates: make(chan struct{}, 4)}
	a := NewCounterAggregator(store, "edge/boot", time.Second)
	a.AddLikes("r", 5)
	a.SetOnline("r", 2)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	failures := make(chan error, 4)
	go func() {
		a.Run(ctx, 5*time.Millisecond, func(err error) { failures <- err })
		close(done)
	}()
	select {
	case <-store.updates:
	case <-time.After(time.Second):
		t.Fatal("periodic flush did not run")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("periodic flush did not stop")
	}
	got, err := store.Read(context.Background(), "r")
	if err != nil || got != (CounterSnapshot{Likes: 5, Online: 2}) {
		t.Fatalf("periodic snapshot: %+v %v", got, err)
	}
}
