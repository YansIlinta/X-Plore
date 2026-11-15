package room

import (
	"context"
	"errors"
	"github.com/YansIlinta/X-Plore/api"
	"testing"
	"time"
)

func cached(seq, prev uint64, id string) api.Event {
	return api.Event{Room: "r", Seq: seq, PrevSeq: prev, Key: api.BusinessKey{Room: "r", UID: "u", Scope: "s", ClientMsgID: id}, Body: []byte(id)}
}
func TestCacheRequiresCompletePrevCoverage(t *testing.T) {
	m := NewMemoryRecentCache(4096)
	e10, e1001 := cached(10, 0, "a"), cached(1001, 10, "b")
	if err := m.PutCommitted(context.Background(), 1, []api.Event{e1001}); err != nil {
		t.Fatal(err)
	}
	if _, hit, err := m.GetRange(context.Background(), CacheRange{1, "r", 0, 1001}); err != nil || hit {
		t.Fatal("partial prefix claimed complete")
	}
	if err := m.PutCommitted(context.Background(), 1, []api.Event{e10}); err != nil {
		t.Fatal(err)
	}
	coverage, hit, err := m.GetRange(context.Background(), CacheRange{1, "r", 0, 1001})
	if err != nil || !hit || len(coverage.Events) != 2 || coverage.Events[1].PrevSeq != 10 {
		t.Fatalf("jump chain missing: %+v", coverage)
	}
	if _, hit, err = m.GetRange(context.Background(), CacheRange{2, "r", 0, 1001}); err != nil || hit {
		t.Fatal("schema version mixed")
	}
	changed := e10
	changed.Body = []byte("different")
	if m.PutCommitted(context.Background(), 1, []api.Event{changed}) == nil {
		t.Fatal("event conflict ignored")
	}
	if err = m.Evict(context.Background(), "r", 10); err != nil {
		t.Fatal(err)
	}
	if _, hit, err = m.GetRange(context.Background(), CacheRange{1, "r", 0, 1001}); err != nil || hit {
		t.Fatal("eviction still reports full range")
	}
	if _, hit, err = m.GetRange(context.Background(), CacheRange{1, "r", 10, 1001}); err != nil || !hit {
		t.Fatal("remaining suffix must cover known boundary")
	}
}
func TestCacheBoundedAndOwnsBytes(t *testing.T) {
	a, b := cached(10, 0, "a"), cached(1001, 10, "b")
	m := NewMemoryRecentCache(cacheBytes(a))
	if err := m.PutCommitted(context.Background(), 1, []api.Event{a, b}); err != nil {
		t.Fatal(err)
	}
	if _, hit, err := m.GetRange(context.Background(), CacheRange{1, "r", 0, 1001}); err != nil || hit {
		t.Fatal("budget did not evict")
	}
	b.Body[0] = 'x'
	got, hit, err := m.GetRange(context.Background(), CacheRange{1, "r", 10, 1001})
	if err != nil || !hit || string(got.Events[0].Body) != "b" {
		t.Fatal("input alias")
	}
}
func TestCountersComponentsAndExpiry(t *testing.T) {
	now := time.Unix(100, 0)
	m := NewMemoryCounterStore(func() time.Time { return now })
	ctx := context.Background()
	if err := m.AddLikes(ctx, "r", 12); err != nil {
		t.Fatal(err)
	}
	if err := m.AddLikes(ctx, "r", 8); err != nil {
		t.Fatal(err)
	}
	if err := m.SetOnline(ctx, "r", "edge/boot1", 5, 2*time.Second); err != nil {
		t.Fatal(err)
	}
	if err := m.SetOnline(ctx, "r", "other/boot1", 3, 10*time.Second); err != nil {
		t.Fatal(err)
	}
	now = now.Add(time.Second)
	if err := m.SetOnline(ctx, "r", "edge/boot2", 7, 10*time.Second); err != nil {
		t.Fatal(err)
	}
	s, _ := m.Read(ctx, "r")
	if s.Likes != 20 || s.Online != 15 {
		t.Fatalf("boot overlap: %+v", s)
	}
	now = now.Add(time.Second)
	s, _ = m.Read(ctx, "r")
	if s.Online != 10 {
		t.Fatalf("old boot did not expire at boundary: %+v", s)
	}
	if err := m.SetOnline(ctx, "r", "edge/boot2", 4, 10*time.Second); err != nil {
		t.Fatal(err)
	}
	s, _ = m.Read(ctx, "r")
	if s.Online != 7 {
		t.Fatal("component update added instead of replaced")
	}
	now = now.Add(11 * time.Second)
	s, _ = m.Read(ctx, "r")
	if s.Online != 0 || s.Likes != 20 {
		t.Fatalf("expiry changed likes: %+v", s)
	}
}

func TestCacheCancellationIsNotMiss(t *testing.T) {
	m := NewMemoryRecentCache(4096)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, hit, err := m.GetRange(ctx, CacheRange{1, "r", 0, 10}); hit || !errors.Is(err, context.Canceled) {
		t.Fatal("cancellation treated as cache miss", err)
	}
	if err := m.PutCommitted(ctx, 1, []api.Event{cached(10, 0, "a")}); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if err := m.Evict(ctx, "r", 10); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}
