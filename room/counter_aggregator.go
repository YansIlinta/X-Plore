package room

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"sync"
	"time"
)

// CounterAggregator 在 Edge 本地聚合，网络 I/O 只由独立的周期任务或显式 Flush 执行。
type CounterAggregator struct {
	store     CounterStore
	edgeBoot  string
	onlineTTL time.Duration
	flushMu   sync.Mutex
	mu        sync.Mutex
	likes     map[string]uint64
	online    map[string]uint64
}

func NewCounterAggregator(store CounterStore, edgeBoot string, onlineTTL time.Duration) *CounterAggregator {
	return &CounterAggregator{
		store: store, edgeBoot: edgeBoot, onlineTTL: onlineTTL,
		likes: make(map[string]uint64), online: make(map[string]uint64),
	}
}

func (a *CounterAggregator) AddLikes(room string, delta uint64) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.likes[room] += delta
}

func (a *CounterAggregator) SetOnline(room string, n uint64) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.online[room] = n
}

func (a *CounterAggregator) Flush(ctx context.Context) error {
	a.flushMu.Lock()
	defer a.flushMu.Unlock()
	a.mu.Lock()
	likes := a.likes
	a.likes = make(map[string]uint64)
	online := maps.Clone(a.online)
	a.mu.Unlock()
	var failures []error
	for room, delta := range likes {
		// 响应丢失时 INCRBY 可能已执行；近似计数宁可少计，也不盲目重新入队导致多计。
		if err := a.store.AddLikes(ctx, room, delta); err != nil {
			failures = append(failures, fmt.Errorf("flush likes %q: %w", room, err))
		}
	}
	for room, n := range online {
		if err := a.store.SetOnline(ctx, room, a.edgeBoot, n, a.onlineTTL); err != nil {
			failures = append(failures, fmt.Errorf("heartbeat online %q: %w", room, err))
			continue
		}
		if n == 0 {
			a.mu.Lock()
			if a.online[room] == 0 {
				delete(a.online, room)
			}
			a.mu.Unlock()
		}
	}
	return errors.Join(failures...)
}

// Run 的 interval 应小于 onlineTTL。失败通过 onError 显式报告；下周期心跳覆盖可恢复在线数。
// 退出不在取消的 context 上补发；进程崩溃/退出后的分量由 Redis TTL 收敛。
func (a *CounterAggregator) Run(ctx context.Context, interval time.Duration, onError func(error)) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := a.Flush(ctx); err != nil {
				onError(err)
			}
		}
	}
}
