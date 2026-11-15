package room

import (
	"context"
	"fmt"
	"math"
	"os"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func redisCountersForTest(t *testing.T) *RedisCounterStore {
	t.Helper()
	addr := os.Getenv("XPLORE_REDIS_ADDR")
	if addr == "" {
		t.Skip("XPLORE_REDIS_ADDR unset; real Redis integration test")
	}
	s := NewRedisCounterStore(&redis.Options{Addr: addr}, fmt.Sprintf("xplore:test:%s:%d", t.Name(), time.Now().UnixNano()), time.Second)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := s.client.Del(ctx, s.keys("r")...).Err(); err != nil {
			t.Error(err)
		}
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	})
	if err := s.client.Ping(context.Background()).Err(); err != nil {
		t.Fatal(err)
	}
	return s
}

func TestRedisCountersIntegrationComponentsExpireIndependently(t *testing.T) {
	s := redisCountersForTest(t)
	ctx := context.Background()
	if err := s.AddLikes(ctx, "r", 12); err != nil {
		t.Fatal(err)
	}
	if err := s.AddLikes(ctx, "r", 8); err != nil {
		t.Fatal(err)
	}
	if err := s.SetOnline(ctx, "r", "dead/boot", 5, 80*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	if err := s.SetOnline(ctx, "r", "live/boot", 3, 2*time.Second); err != nil {
		t.Fatal(err)
	}
	got, err := s.Read(ctx, "r")
	if err != nil || got != (CounterSnapshot{Likes: 20, Online: 8}) {
		t.Fatalf("initial snapshot: %+v %v", got, err)
	}
	time.Sleep(120 * time.Millisecond)
	if err = s.SetOnline(ctx, "r", "live/boot", 7, 2*time.Second); err != nil {
		t.Fatal(err)
	}
	got, err = s.Read(ctx, "r")
	if err != nil || got != (CounterSnapshot{Likes: 20, Online: 7}) {
		t.Fatalf("live heartbeat resurrected dead boot: %+v %v", got, err)
	}
	if n, err := s.client.HLen(ctx, s.keys("r")[1]).Result(); err != nil || n != 1 {
		t.Fatalf("expired component retained: n=%d err=%v", n, err)
	}
	if err = s.SetOnline(ctx, "r", "live/boot", 0, time.Second); err != nil {
		t.Fatal(err)
	}
	got, err = s.Read(ctx, "r")
	if err != nil || got != (CounterSnapshot{Likes: 20}) {
		t.Fatalf("last viewer did not leave: %+v %v", got, err)
	}
	t.Log("Redis components: stale boot expired despite live heartbeat; zero removes last component; likes=20")
}

func TestRedisCountersIntegrationReadPrunesAndIdleKeysExpire(t *testing.T) {
	s := redisCountersForTest(t)
	ctx := context.Background()
	if err := s.SetOnline(ctx, "r", "long", 11, 450*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	if err := s.SetOnline(ctx, "r", "short", 2, 80*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	time.Sleep(120 * time.Millisecond)
	got, err := s.Read(ctx, "r")
	if err != nil || got.Online != 11 {
		t.Fatalf("short TTL truncated long component or read kept stale count: %+v %v", got, err)
	}
	time.Sleep(400 * time.Millisecond)
	if n, err := s.client.Exists(ctx, s.keys("r")[1:]...).Result(); err != nil || n != 0 {
		t.Fatalf("idle online keys leaked: n=%d err=%v", n, err)
	}
	got, err = s.Read(ctx, "r")
	if err != nil || got.Online != 0 {
		t.Fatalf("idle online did not converge to zero: %+v %v", got, err)
	}
	t.Log("Redis expiry: short boot expired independently, idle hash/ZSET both expired, online=0")
}

func TestRedisCountersIntegrationIntegerRangeAndCancellation(t *testing.T) {
	s := redisCountersForTest(t)
	ctx := context.Background()
	if err := s.AddLikes(ctx, "r", math.MaxUint64); err == nil {
		t.Fatal("uint64 like delta wrapped to Redis signed integer")
	}
	if err := s.AddLikes(ctx, "r", math.MaxInt64); err != nil {
		t.Fatal(err)
	}
	if err := s.AddLikes(ctx, "r", 1); err == nil {
		t.Fatal("Redis overflow was hidden")
	}
	const exact = uint64(1<<53 + 1)
	if err := s.SetOnline(ctx, "r", "large", exact, time.Second); err != nil {
		t.Fatal(err)
	}
	got, err := s.Read(ctx, "r")
	if err != nil || got.Likes != math.MaxInt64 || got.Online != exact {
		t.Fatalf("Lua floating point rounded counters: %+v %v", got, err)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := s.Read(canceled, "r"); err == nil {
		t.Fatal("canceled Redis read succeeded")
	}
}

func TestRedisCountersIntegrationAggregator(t *testing.T) {
	s := redisCountersForTest(t)
	ctx := context.Background()
	a := NewCounterAggregator(s, "edge/boot", time.Second)
	for range 100 {
		a.AddLikes("r", 1)
	}
	a.SetOnline("r", 3)
	if err := a.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if err := a.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	got, err := s.Read(ctx, "r")
	if err != nil || got != (CounterSnapshot{Likes: 100, Online: 3}) {
		t.Fatalf("Redis batch/heartbeat: %+v %v", got, err)
	}
	a.SetOnline("r", 0)
	if err = a.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	got, err = s.Read(ctx, "r")
	if err != nil || got != (CounterSnapshot{Likes: 100}) {
		t.Fatalf("Redis aggregator leave: %+v %v", got, err)
	}
}
