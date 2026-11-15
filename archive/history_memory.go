package archive

import (
	"bytes"
	"context"
	"github.com/YansIlinta/X-Plore/api"
	"sync"
)

type checkpointKey struct {
	Consumer string
	Source   Source
}
type eventKey struct {
	Room string
	Seq  uint64
}

// MemoryHistoryStore 是事务语义假实现，复制整张表用于验证回滚，不用于生产容量测试。
type MemoryHistoryStore struct {
	mu          sync.Mutex
	events      map[eventKey]api.Event
	business    map[api.BusinessKey]eventKey
	successors  map[eventKey]eventKey
	visible     map[string]uint64
	checkpoints map[checkpointKey]Checkpoint
}

func NewMemoryHistoryStore() *MemoryHistoryStore {
	return &MemoryHistoryStore{events: map[eventKey]api.Event{}, business: map[api.BusinessKey]eventKey{}, successors: map[eventKey]eventKey{}, visible: map[string]uint64{}, checkpoints: map[checkpointKey]Checkpoint{}}
}
func (m *MemoryHistoryStore) Checkpoint(ctx context.Context, a Assignment) (Checkpoint, error) {
	if err := ctx.Err(); err != nil {
		return Checkpoint{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	key := checkpointKey{a.Consumer, a.Source}
	cp, ok := m.checkpoints[key]
	if ok && a.Generation < cp.Generation {
		return Checkpoint{}, failure(api.CodeConflict, "stale consumer generation")
	}
	if !ok {
		cp.Position = Position(a.Source, "")
	}
	cp.Generation = a.Generation
	m.checkpoints[key] = cp
	return cp, nil
}
func sameEvent(a, b api.Event) bool {
	bodyA, bodyB := a.Body, b.Body
	a.Body = nil
	b.Body = nil
	return a.Room == b.Room && a.Seq == b.Seq && a.PrevSeq == b.PrevSeq && a.GroupID == b.GroupID && a.AcceptedIndex == b.AcceptedIndex && a.OwnerEpoch == b.OwnerEpoch && a.AcceptViewEpoch == b.AcceptViewEpoch && a.Key == b.Key && a.OriginalHash == b.OriginalHash && a.PayloadHash == b.PayloadHash && a.AcceptedAt == b.AcceptedAt && bytes.Equal(bodyA, bodyB)
}
func copyMap[K comparable, V any](src map[K]V) map[K]V {
	dst := make(map[K]V, len(src))
	for k, v := range src {
		dst[k] = v
	}
	return dst
}
func (m *MemoryHistoryStore) ApplyBatch(ctx context.Context, b ArchiveBatch) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	key := checkpointKey{b.Assignment.Consumer, b.Assignment.Source}
	cp, ok := m.checkpoints[key]
	if !ok || cp.Generation != b.Assignment.Generation {
		return failure(api.CodeConflict, "consumer generation not assigned")
	}
	if cp.Position != b.From || b.Through.Source() != b.Assignment.Source {
		return failure(api.CodeConflict, "checkpoint/source mismatch")
	}
	events, business, successors, visible := copyMap(m.events), copyMap(m.business), copyMap(m.successors), copyMap(m.visible)
	for _, e := range b.Events {
		if e.Seq == 0 || e.PrevSeq >= e.Seq || e.Room != e.Key.Room {
			return failure(api.CodeConflict, "invalid canonical chain")
		}
		k, p := eventKey{e.Room, e.Seq}, eventKey{e.Room, e.PrevSeq}
		if old, exists := events[k]; exists {
			if !sameEvent(old, e) {
				return failure(api.CodeConflict, "canonical event differs")
			}
			continue
		}
		if old, exists := business[e.Key]; exists && old != k {
			return failure(api.CodeConflict, "business key already assigned")
		}
		if old, exists := successors[p]; exists && old != k {
			return failure(api.CodeConflict, "prev_seq already has successor")
		}
		events[k] = cloneEvent(e)
		business[e.Key] = k
		successors[p] = k
	}
	for _, e := range b.Events {
		cursor := visible[e.Room]
		for {
			next, exists := successors[eventKey{e.Room, cursor}]
			if !exists {
				break
			}
			cursor = next.Seq
		}
		visible[e.Room] = cursor
	}
	m.events, m.business, m.successors, m.visible = events, business, successors, visible
	cp.Position = b.Through
	m.checkpoints[key] = cp
	return nil
}
func (m *MemoryHistoryStore) ReadPrefix(ctx context.Context, r PrefixRequest) (Prefix, error) {
	if err := ctx.Err(); err != nil {
		return Prefix{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	out := Prefix{NextCursor: r.AfterSeq, Visible: m.visible[r.Room]}
	if r.AfterSeq > r.UntilSeq || r.MaxBytes <= 0 {
		return out, failure(api.CodeInvalidConfig, "invalid prefix range or byte limit")
	}
	if r.AfterSeq != 0 {
		cursor := uint64(0)
		for cursor < r.AfterSeq {
			next, ok := m.successors[eventKey{r.Room, cursor}]
			if !ok {
				break
			}
			cursor = next.Seq
		}
		if cursor != r.AfterSeq || cursor > out.Visible {
			return out, failure(api.CodeNeedReplay, "cursor is not a visible boundary")
		}
	}
	used := 0
	for out.NextCursor < r.UntilSeq {
		k, ok := m.successors[eventKey{r.Room, out.NextCursor}]
		if !ok || k.Seq > out.Visible || k.Seq > r.UntilSeq {
			break
		}
		e := m.events[k]
		n := eventBytes(e)
		if used+n > r.MaxBytes {
			if len(out.Events) == 0 {
				return out, failure(api.CodeBusy, "first event exceeds byte limit")
			}
			break
		}
		out.Events = append(out.Events, cloneEvent(e))
		used += n
		out.NextCursor = e.Seq
	}
	out.Complete = out.NextCursor == r.UntilSeq
	return out, nil
}

func (m *MemoryHistoryStore) VerifyEvents(ctx context.Context, assignment Assignment, position SourcePosition, events []api.Event) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	cp, ok := m.checkpoints[checkpointKey{assignment.Consumer, assignment.Source}]
	if !ok || cp.Generation != assignment.Generation || cp.Position != position {
		return failure(api.CodeConflict, "history checkpoint changed during verification")
	}
	for _, event := range events {
		stored, ok := m.events[eventKey{event.Room, event.Seq}]
		if !ok || !sameEvent(stored, event) {
			return failure(api.CodeConflict, "broker prefix differs from committed history")
		}
	}
	return nil
}

var _ HistoryStore = (*MemoryHistoryStore)(nil)
var _ HistoryVerifier = (*MemoryHistoryStore)(nil)
