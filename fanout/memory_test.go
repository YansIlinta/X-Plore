package fanout

import (
	"context"
	"errors"
	"github.com/YansIlinta/X-Plore/api"
	"testing"
)

func liveEvent(seq, prev uint64) api.Event {
	return api.Event{Room: "r", Seq: seq, PrevSeq: prev, Key: api.BusinessKey{Room: "r"}, Body: []byte("event")}
}
func TestLiveBroadcastAndJump(t *testing.T) {
	ctx := context.Background()
	m := NewMemoryLiveTransport(4096, 2)
	a, err := m.Open(ctx, OpenRequest{Room: "r", ViewEpoch: 1, Targets: []Target{{"edge-a", "boot", 0}}, CreditBytes: 4096})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	b, err := m.Open(ctx, OpenRequest{Room: "r", ViewEpoch: 1, Targets: []Target{{"edge-b", "boot", 0}}, CreditBytes: 4096})
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	for _, e := range []api.Event{liveEvent(10, 0), liveEvent(1001, 10)} {
		m.Publish(e, 1)
		for _, s := range []Stream{a, b} {
			d, err := s.Recv(ctx)
			if err != nil || d.Event.Seq != e.Seq {
				t.Fatalf("broadcast lost %d: %+v %v", e.Seq, d, err)
			}
			if err = s.Grant(deliveryBytes(d.Event, d.Targets)); err != nil {
				t.Fatal(err)
			}
		}
	}
}
func TestLiveGapAndCreditNeedReplay(t *testing.T) {
	ctx := context.Background()
	for _, gap := range []bool{false, true} {
		m := NewMemoryLiveTransport(128, 1)
		s, err := m.Open(ctx, OpenRequest{Room: "r", ViewEpoch: 1, CreditBytes: 128})
		if err != nil {
			t.Fatal(err)
		}
		if gap {
			m.Publish(liveEvent(1001, 10), 1)
		} else {
			m.Publish(liveEvent(10, 0), 1)
			m.Publish(liveEvent(1001, 10), 1)
		}
		_, err = s.Recv(ctx)
		var status *api.StatusError
		if !errors.As(err, &status) || status.Code != api.CodeNeedReplay {
			t.Fatal("missing replay signal", err)
		}
		s.Close()
	}
}
func TestLiveCancelAndSubscriberBudget(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	m := NewMemoryLiveTransport(4096, 1)
	s, err := m.Open(ctx, OpenRequest{Room: "r", CreditBytes: 4096})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = m.Open(ctx, OpenRequest{Room: "r", CreditBytes: 4096}); err == nil {
		t.Fatal("unbounded subscriptions")
	}
	cancel()
	if _, err = s.Recv(context.Background()); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	s.Close()
}
func TestRedisChannelAndScriptedPlanner(t *testing.T) {
	if RedisChannel("lab", "r", "0") == RedisChannel("lab", "r", "1") || RedisChannel("lab", "r", "0") == RedisChannel("other", "r", "0") {
		t.Fatal("redis shard/environment channel collision")
	}
	p := &MemoryPlanner{Candidate: CandidatePlan{PlanID: "test", Snapshot: TargetSnapshot{Targets: []Target{{"e", "b", 0}}}, Arcs: []Arc{{ArcID: "a", Length: 1}}}}
	result, err := p.Plan(TargetSnapshot{}, Heat{}, PreviousView{}, Budget{})
	if err != nil {
		t.Fatal(err)
	}
	result.Snapshot.Targets[0].EdgeID = "changed"
	result.Arcs[0].Length = 2
	if p.Candidate.Snapshot.Targets[0].EdgeID != "e" || p.Candidate.Arcs[0].Length != 1 {
		t.Fatal("fake planner leaked mutable slices")
	}
}
