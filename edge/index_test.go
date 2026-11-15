package edge

import (
	"context"
	"testing"
	"time"

	"github.com/YansIlinta/X-Plore/api"
)

func TestMapIndexBucketsAndReverseMultipleConnections(t *testing.T) {
	idx := newMapIndex(32)
	a, b := &Connection{UID: "same"}, &Connection{UID: "same"}
	idx.Add("r", a)
	idx.Add("r", b)
	idx.Add("other", a)
	if len(idx.Snapshot("r")) != 2 || len(idx.Rooms(a)) != 2 {
		t.Fatal("same uid connections collapsed or reverse incomplete")
	}
	idx.Remove("r", a)
	if len(idx.Snapshot("r")) != 1 || idx.Snapshot("r")[0] != b || len(idx.Rooms(a)) != 1 {
		t.Fatal("leave affected another connection")
	}
	idx.Remove("other", a)
	if len(idx.Rooms(a)) != 0 {
		t.Fatal("reverse connection leaked")
	}
}
func TestByteQueueBoundedSharedAndNonblocking(t *testing.T) {
	q := newByteQueue(17)
	data := []byte("abc")
	if !q.push(data) || q.push(data) {
		t.Fatal("byte budget ignored")
	}
	frame, err := q.pop(context.Background())
	if err != nil || &frame.data[0] != &data[0] {
		t.Fatal("shared immutable encoding copied")
	}
	if !q.push(data) {
		t.Fatal("consumed byte credit not returned")
	}
	start := time.Now()
	for i := 0; i < 1000; i++ {
		if q.push(data) {
			t.Fatal("queue exceeds limit")
		}
	}
	if time.Since(start) > time.Second {
		t.Fatal("full queue blocked publisher")
	}
}
func TestSlowConnectionDropDoesNotBlockFastConnection(t *testing.T) {
	s := &Server{config: Config{SlowPolicy: "drop"}, index: newMapIndex(2)}
	slow := &Connection{in: newBatchQueue(128)}
	fast := &Connection{in: newBatchQueue(1024)}
	s.index.Add("r", slow)
	s.index.Add("r", fast)
	h := roomHub{server: s, room: "r"}
	b := batch{room: "r", data: make([]byte, 64)}
	h.broadcast(b)
	h.broadcast(b)
	if len(slow.in.items) != 1 || len(fast.in.items) != 2 {
		t.Fatalf("slow=%d fast=%d", len(slow.in.items), len(fast.in.items))
	}
	if &slow.in.items[0].data[0] != &fast.in.items[0].data[0] {
		t.Fatal("batch was encoded/copied per connection")
	}
}
func TestReplayQueueFullDoesNotAdvanceOrClaimComplete(t *testing.T) {
	backend := &smallBackend{event: api.Event{Room: "r", Seq: 10, PrevSeq: 0}}
	c := &Connection{server: &Server{backend: backend, config: Config{QueueBytes: 4096, WriteTimeout: time.Second, SlowPolicy: "drop"}}, ctx: context.Background(), out: newByteQueue(32)}
	sub := &subscription{seen: make(map[uint64][32]byte)}
	if err := c.replay("r", sub, 10); err != errQueueFull || sub.queued != 0 {
		t.Fatalf("err=%v queued=%d", err, sub.queued)
	}
}

type smallBackend struct{ event api.Event }

func (b *smallBackend) Append(context.Context, api.AppendRequest) (api.AcceptResult, error) {
	return api.AcceptResult{}, nil
}
func (b *smallBackend) ReadHead(context.Context, string) (api.ReadHead, error) {
	return api.ReadHead{}, nil
}
func (b *smallBackend) ReadRange(context.Context, api.ReadRangeRequest) (api.ReadRangeResult, error) {
	return api.ReadRangeResult{Events: []api.Event{b.event}, NextCursor: api.Cursor{Room: "r", Seq: 10}, UntilSeq: 10, Complete: true}, nil
}
