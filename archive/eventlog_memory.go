package archive

import (
	"context"
	"github.com/YansIlinta/X-Plore/api"
	"strconv"
	"sync"
)

type memoryConsumer struct {
	generation              uint64
	acknowledged, delivered int
}

// MemoryEventLog 仅模拟连续确认及 generation fencing，无持久性；Token 是此 fake 私有格式。
type MemoryEventLog struct {
	mu        sync.Mutex
	records   map[Source][]api.Event
	consumers map[checkpointKey]memoryConsumer
}

func NewMemoryEventLog() *MemoryEventLog {
	return &MemoryEventLog{records: map[Source][]api.Event{}, consumers: map[checkpointKey]memoryConsumer{}}
}
func memoryPosition(s Source, n int) SourcePosition {
	if n == 0 {
		return Position(s, "")
	}
	return Position(s, strconv.Itoa(n))
}
func memoryOffset(s Source, p SourcePosition) (int, error) {
	if s != p.Source() {
		return 0, failure(api.CodeConflict, "position source mismatch")
	}
	if p.Token == "" {
		return 0, nil
	}
	n, err := strconv.Atoi(p.Token)
	if err != nil || n < 1 {
		return 0, failure(api.CodeConflict, "invalid memory token")
	}
	return n, nil
}
func (m *MemoryEventLog) Produce(ctx context.Context, s Source, events []api.Event) ([]SourcePosition, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s.Engine != "memory" {
		return nil, failure(api.CodeUnsupported, "MemoryEventLog requires memory engine")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]SourcePosition, 0, len(events))
	for _, e := range events {
		m.records[s] = append(m.records[s], cloneEvent(e))
		out = append(out, memoryPosition(s, len(m.records[s])))
	}
	return out, nil
}
func (m *MemoryEventLog) Assign(ctx context.Context, a Assignment) (SourcePosition, error) {
	if err := ctx.Err(); err != nil {
		return SourcePosition{}, err
	}
	if a.Source.Engine != "memory" {
		return SourcePosition{}, failure(api.CodeUnsupported, "MemoryEventLog requires memory engine")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	k := checkpointKey{a.Consumer, a.Source}
	c, ok := m.consumers[k]
	if ok && a.Generation < c.generation {
		return SourcePosition{}, failure(api.CodeConflict, "stale consumer generation")
	}
	if !ok || a.Generation > c.generation {
		c.delivered = c.acknowledged
	}
	c.generation = a.Generation
	m.consumers[k] = c
	return memoryPosition(a.Source, c.acknowledged), nil
}
func (m *MemoryEventLog) Fetch(ctx context.Context, a Assignment, after SourcePosition, maxBytes int) ([]Record, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	k := checkpointKey{a.Consumer, a.Source}
	c, ok := m.consumers[k]
	if !ok || c.generation != a.Generation {
		return nil, failure(api.CodeConflict, "consumer generation not assigned")
	}
	n, err := memoryOffset(a.Source, after)
	if err != nil {
		return nil, err
	}
	if maxBytes <= 0 {
		return nil, failure(api.CodeInvalidConfig, "positive byte limit required")
	}
	if n < c.acknowledged || n > c.delivered {
		return nil, failure(api.CodeConflict, "fetch must continue fetched prefix")
	}
	out := []Record{}
	used := 0
	for i := n; i < len(m.records[a.Source]); i++ {
		e := m.records[a.Source][i]
		size := eventBytes(e)
		if used+size > maxBytes {
			if len(out) == 0 {
				return nil, failure(api.CodeBusy, "next event exceeds fetch byte limit")
			}
			break
		}
		out = append(out, Record{memoryPosition(a.Source, i+1), cloneEvent(e)})
		used += size
		if i+1 > c.delivered {
			c.delivered = i + 1
		}
	}
	m.consumers[k] = c
	return out, nil
}
func (m *MemoryEventLog) Ack(ctx context.Context, a Assignment, through SourcePosition) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	k := checkpointKey{a.Consumer, a.Source}
	c, ok := m.consumers[k]
	if !ok || c.generation != a.Generation {
		return failure(api.CodeConflict, "consumer generation not assigned")
	}
	n, err := memoryOffset(a.Source, through)
	if err != nil {
		return err
	}
	if n < c.acknowledged || n > c.delivered {
		return failure(api.CodeConflict, "ack outside fetched contiguous prefix")
	}
	c.acknowledged = n
	m.consumers[k] = c
	return nil
}

var _ EventLog = (*MemoryEventLog)(nil)
