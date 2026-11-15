// Package room 定义房间外围缓存和近似计数；接纳/FSM 由后续工单实现。
package room

import (
	"bytes"
	"context"
	"github.com/YansIlinta/X-Plore/api"
	"sync"
)

type CacheRange struct {
	Schema             uint32
	Room               string
	AfterSeq, UntilSeq uint64
}
type Coverage struct {
	Schema             uint32
	Room               string
	AfterSeq, UntilSeq uint64
	Events             []api.Event
}

// GetRange 只有找到完整 prev 链到 UntilSeq 才 hit；序号相差不等于事件数量。
// PutCommitted 调用方必须来自 commit/apply，缓存不负责创造接纳事实。
type RecentCache interface {
	GetRange(context.Context, CacheRange) (Coverage, bool, error)
	PutCommitted(context.Context, uint32, []api.Event) error
	Evict(context.Context, string, uint64) error
}
type cacheKey struct {
	schema uint32
	room   string
	seq    uint64
}
type cacheEntry struct {
	key   cacheKey
	event api.Event
	bytes int
}

// MemoryRecentCache 是有界 FIFO 假实现，不冒充生产 local_lru。
type MemoryRecentCache struct {
	mu             sync.Mutex
	maxBytes, used int
	entries        []cacheEntry
}

func NewMemoryRecentCache(maxBytes int) *MemoryRecentCache {
	return &MemoryRecentCache{maxBytes: maxBytes}
}
func cacheBytes(e api.Event) int {
	return len(e.Body) + len(e.Room) + len(e.GroupID) + len(e.OriginalHash) + len(e.PayloadHash) + len(e.Key.Room) + len(e.Key.UID) + len(e.Key.Scope) + len(e.Key.ClientMsgID) + 64
}
func copyEvent(e api.Event) api.Event { e.Body = append([]byte(nil), e.Body...); return e }
func cacheFailure(code api.Code, message string) error {
	return &api.StatusError{Code: code, Message: message}
}
func sameCached(a, b api.Event) bool {
	return a.Room == b.Room && a.Seq == b.Seq && a.PrevSeq == b.PrevSeq && a.Key == b.Key && a.GroupID == b.GroupID && a.AcceptedIndex == b.AcceptedIndex && a.OwnerEpoch == b.OwnerEpoch && a.AcceptViewEpoch == b.AcceptViewEpoch && a.OriginalHash == b.OriginalHash && a.PayloadHash == b.PayloadHash && a.AcceptedAt == b.AcceptedAt && bytes.Equal(a.Body, b.Body)
}
func (m *MemoryRecentCache) PutCommitted(ctx context.Context, schema uint32, events []api.Event) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	entries := append([]cacheEntry(nil), m.entries...)
	used := m.used
	for _, e := range events {
		if e.Seq == 0 || e.PrevSeq >= e.Seq || e.Key.Room != e.Room {
			return cacheFailure(api.CodeConflict, "invalid canonical event")
		}
		key := cacheKey{schema, e.Room, e.Seq}
		duplicate := false
		for _, old := range entries {
			if old.key == key {
				if !sameCached(old.event, e) {
					return cacheFailure(api.CodeConflict, "cached canonical event differs")
				}
				duplicate = true
				break
			}
			if old.key.schema == schema && old.key.room == e.Room && (old.event.PrevSeq == e.PrevSeq || old.event.Key == e.Key) {
				return cacheFailure(api.CodeConflict, "cached canonical chain conflicts")
			}
		}
		if duplicate {
			continue
		}
		size := cacheBytes(e)
		if size > m.maxBytes {
			continue
		}
		entries = append(entries, cacheEntry{key, copyEvent(e), size})
		used += size
		for used > m.maxBytes {
			used -= entries[0].bytes
			entries = entries[1:]
		}
	}
	m.entries, m.used = entries, used
	return nil
}
func (m *MemoryRecentCache) GetRange(ctx context.Context, r CacheRange) (Coverage, bool, error) {
	if err := ctx.Err(); err != nil {
		return Coverage{}, false, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	out := Coverage{Schema: r.Schema, Room: r.Room, AfterSeq: r.AfterSeq, UntilSeq: r.UntilSeq}
	if r.AfterSeq > r.UntilSeq {
		return Coverage{}, false, nil
	}
	cursor := r.AfterSeq
	for cursor < r.UntilSeq {
		found := false
		for _, entry := range m.entries {
			e := entry.event
			if entry.key.schema == r.Schema && e.Room == r.Room && e.PrevSeq == cursor && e.Seq <= r.UntilSeq {
				out.Events = append(out.Events, copyEvent(e))
				cursor = e.Seq
				found = true
				break
			}
		}
		if !found {
			return Coverage{}, false, nil
		}
	}
	return out, true, nil
}
func (m *MemoryRecentCache) Evict(ctx context.Context, room string, throughSeq uint64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	kept := make([]cacheEntry, 0, len(m.entries))
	for _, e := range m.entries {
		if e.key.room == room && e.key.seq <= throughSeq {
			m.used -= e.bytes
		} else {
			kept = append(kept, e)
		}
	}
	m.entries = kept
	return nil
}

var _ RecentCache = (*MemoryRecentCache)(nil)
