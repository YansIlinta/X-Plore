package archive

import (
	"context"
	"errors"
	"github.com/YansIlinta/X-Plore/api"
	"testing"
)

func event(seq, prev uint64, id string) api.Event {
	return api.Event{Room: "r", Seq: seq, PrevSeq: prev, GroupID: "g", AcceptedIndex: seq, OwnerEpoch: 1, AcceptViewEpoch: 1, Key: api.BusinessKey{Room: "r", UID: "u", Scope: "s", ClientMsgID: id}, OriginalHash: "aA==", PayloadHash: "aA==", Body: []byte(id), AcceptedAt: 1}
}
func expectCode(t *testing.T, err error, code api.Code) {
	t.Helper()
	var status *api.StatusError
	if !errors.As(err, &status) || status.Code != code {
		t.Fatalf("got %v, want %s", err, code)
	}
}
func TestHistoryAtomicPrefixAndGeneration(t *testing.T) {
	ctx := context.Background()
	m := NewMemoryHistoryStore()
	a := Assignment{"c", Source{"memory", "events", "0"}, 1}
	cp, err := m.Checkpoint(ctx, a)
	if err != nil {
		t.Fatal(err)
	}
	e10, e1001 := event(10, 0, "a"), event(1001, 10, "b")
	p1, p2 := Position(a.Source, "1"), Position(a.Source, "2")
	if err = m.ApplyBatch(ctx, ArchiveBatch{a, cp.Position, p1, []api.Event{e1001}}); err != nil {
		t.Fatal(err)
	}
	p, _ := m.ReadPrefix(ctx, PrefixRequest{"r", 0, 1001, 4096})
	if p.Visible != 0 || p.Complete || len(p.Events) != 0 {
		t.Fatalf("disconnected event became visible: %+v", p)
	}
	if err = m.ApplyBatch(ctx, ArchiveBatch{a, p1, p2, []api.Event{e10}}); err != nil {
		t.Fatal(err)
	}
	p, err = m.ReadPrefix(ctx, PrefixRequest{"r", 0, 1001, 4096})
	if err != nil || !p.Complete || len(p.Events) != 2 || p.Events[1].PrevSeq != 10 {
		t.Fatalf("jump chain: %+v %v", p, err)
	}
	p.Events[0].Body[0] = 'x'
	again, _ := m.ReadPrefix(ctx, PrefixRequest{"r", 0, 10, 4096})
	if string(again.Events[0].Body) != "a" {
		t.Fatal("mutable result aliases store")
	}
	conflict := e1001
	conflict.Body = []byte("different")
	err = m.ApplyBatch(ctx, ArchiveBatch{a, p2, Position(a.Source, "3"), []api.Event{event(2000, 1001, "c"), conflict}})
	expectCode(t, err, api.CodeConflict)
	p, _ = m.ReadPrefix(ctx, PrefixRequest{"r", 1001, 2000, 4096})
	if p.Visible != 1001 || len(p.Events) != 0 {
		t.Fatalf("failed transaction leaked: %+v", p)
	}
	cp, _ = m.Checkpoint(ctx, a)
	if cp.Position != p2 {
		t.Fatal("failed transaction advanced checkpoint")
	}
	a2 := a
	a2.Generation = 2
	cp, err = m.Checkpoint(ctx, a2)
	if err != nil || cp.Position != p2 {
		t.Fatal("generation lost checkpoint", err)
	}
	expectCode(t, m.ApplyBatch(ctx, ArchiveBatch{a, p2, p2, nil}), api.CodeConflict)
}
func TestHistoryUniqueKeysAndBounds(t *testing.T) {
	ctx := context.Background()
	m := NewMemoryHistoryStore()
	a := Assignment{"c", Source{"memory", "e", "0"}, 1}
	cp, _ := m.Checkpoint(ctx, a)
	first := event(10, 0, "a")
	p1 := Position(a.Source, "1")
	if err := m.ApplyBatch(ctx, ArchiveBatch{a, cp.Position, p1, []api.Event{first}}); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []api.Event{event(20, 10, "a"), event(20, 0, "b")} {
		expectCode(t, m.ApplyBatch(ctx, ArchiveBatch{a, p1, Position(a.Source, "2"), []api.Event{bad}}), api.CodeConflict)
	}
	p, err := m.ReadPrefix(ctx, PrefixRequest{"r", 0, 10, 1})
	expectCode(t, err, api.CodeBusy)
	if p.Complete || len(p.Events) != 0 {
		t.Fatal("byte budget ignored")
	}
	_, err = m.ReadPrefix(ctx, PrefixRequest{"r", 5, 10, 4096})
	expectCode(t, err, api.CodeNeedReplay)
}
func TestEventLogContinuousAckAndFence(t *testing.T) {
	ctx := context.Background()
	m := NewMemoryEventLog()
	s := Source{"memory", "e", "0"}
	positions, err := m.Produce(ctx, s, []api.Event{event(10, 0, "a"), event(1001, 10, "b")})
	if err != nil {
		t.Fatal(err)
	}
	a := Assignment{"c", s, 1}
	start, err := m.Assign(ctx, a)
	if err != nil {
		t.Fatal(err)
	}
	expectCode(t, m.Ack(ctx, a, positions[1]), api.CodeConflict)
	got, err := m.Fetch(ctx, a, start, eventBytes(event(10, 0, "a")))
	if err != nil || len(got) != 1 {
		t.Fatal("bounded fetch", len(got), err)
	}
	expectCode(t, m.Ack(ctx, a, positions[1]), api.CodeConflict)
	if err = m.Ack(ctx, a, positions[0]); err != nil {
		t.Fatal(err)
	}
	a2 := a
	a2.Generation = 2
	next, err := m.Assign(ctx, a2)
	if err != nil || next != positions[0] {
		t.Fatal("assignment did not resume", err)
	}
	expectCode(t, m.Ack(ctx, a, positions[0]), api.CodeConflict)
	_, err = m.Fetch(ctx, a2, Position(Source{"memory", "other", "0"}, "1"), 4096)
	expectCode(t, err, api.CodeConflict)
	got, err = m.Fetch(ctx, a2, next, 4096)
	if err != nil || len(got) != 1 || got[0].Event.Seq != 1001 {
		t.Fatal("resume missing event", err)
	}
	if err = m.Ack(ctx, a2, positions[1]); err != nil {
		t.Fatal(err)
	}
}
