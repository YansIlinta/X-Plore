package room

import (
	"context"
	"github.com/YansIlinta/X-Plore/api"
	"sync"
	"time"
)

type CounterSnapshot struct{ Likes, Online uint64 }

// CounterStore 只提供近似最终一致统计，不参与 seq、业务 ACK 或幂等。
// AddLikes 接收 Edge 聚合增量；失败重试可多计，异步持久化由后续适配器负责。
// SetOnline 以 edgeBoot 为分量身份，心跳覆盖本分量及 TTL，不能按用户 INCR/DECR。
type CounterStore interface {
	AddLikes(context.Context, string, uint64) error
	SetOnline(context.Context, string, string, uint64, time.Duration) error
	Read(context.Context, string) (CounterSnapshot, error)
}
type onlineComponent struct {
	count   uint64
	expires time.Time
}

// MemoryCounterStore 通过注入 now 做确定性过期测试；重启 boot 必须由调用方更新。
type MemoryCounterStore struct {
	mu     sync.Mutex
	now    func() time.Time
	likes  map[string]uint64
	online map[string]map[string]onlineComponent
}

func NewMemoryCounterStore(now func() time.Time) *MemoryCounterStore {
	return &MemoryCounterStore{now: now, likes: map[string]uint64{}, online: map[string]map[string]onlineComponent{}}
}
func (m *MemoryCounterStore) AddLikes(ctx context.Context, room string, delta uint64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.likes[room] += delta
	return nil
}
func (m *MemoryCounterStore) SetOnline(ctx context.Context, room, edgeBoot string, n uint64, ttl time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if ttl <= 0 {
		return cacheFailure(api.CodeInvalidConfig, "online TTL must be positive")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.online[room] == nil {
		m.online[room] = map[string]onlineComponent{}
	}
	m.online[room][edgeBoot] = onlineComponent{n, m.now().Add(ttl)}
	return nil
}
func (m *MemoryCounterStore) Read(ctx context.Context, room string) (CounterSnapshot, error) {
	if err := ctx.Err(); err != nil {
		return CounterSnapshot{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	out := CounterSnapshot{Likes: m.likes[room]}
	now := m.now()
	for boot, c := range m.online[room] {
		if !now.Before(c.expires) {
			delete(m.online[room], boot)
			continue
		}
		out.Online += c.count
	}
	return out, nil
}

var _ CounterStore = (*MemoryCounterStore)(nil)
