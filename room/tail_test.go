package room

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/YansIlinta/X-Plore/api"
	"github.com/YansIlinta/X-Plore/fanout"
	"github.com/YansIlinta/X-Plore/internal/raft"
)

type tailNode struct {
	fsm      *FSM
	barriers atomic.Int64
}

func (n *tailNode) Propose(context.Context, []byte, string) (uint64, error) {
	panic("tail cannot propose")
}
func (n *tailNode) Barrier(ctx context.Context) (uint64, error) {
	n.barriers.Add(1)
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	return n.fsm.Applied()
}

func tailFixture(t *testing.T) (*directFSM, *TailSource, *tailNode) {
	d := newDirect(t)
	setupDirect(d)
	d.success(installCommand("tail-first", 0))
	n := &tailNode{fsm: d.f}
	return d, NewTailSource(NewAuthority(n, d.f), d.f), n
}

func tailRequest() fanout.OpenRequest {
	return fanout.OpenRequest{Room: "room", ViewEpoch: 1, Targets: []fanout.Target{{EdgeID: "edge", EdgeBoot: "edge-boot"}}, CreditBytes: 1 << 20}
}

func assertTailCode(t *testing.T, err error, code api.Code) {
	t.Helper()
	var status *api.StatusError
	if !errors.As(err, &status) || status.Code != code {
		t.Fatalf("want %s, got %v", code, err)
	}
}

func TestTailCommitOnlyOneBarrierAndWake(t *testing.T) {
	d, source, node := tailFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	s, err := source.Open(ctx, tailRequest())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	command, err := Encode(draft("uncommitted"))
	if err != nil {
		t.Fatal(err)
	}
	entry := raft.Entry{Index: d.index + 1, Term: 1, Type: raft.EntryCommand, Command: command}
	beforeCommit, stop := context.WithTimeout(ctx, 10*time.Millisecond)
	_, err = s.Recv(beforeCommit)
	stop()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("uncommitted event escaped: %v", err)
	}
	type result struct {
		delivery fanout.Delivery
		err      error
	}
	received := make(chan result, 1)
	go func() { delivery, err := s.Recv(ctx); received <- result{delivery, err} }()
	if err := d.f.Apply(entry); err != nil {
		t.Fatal(err)
	}
	d.index++
	got := <-received
	if got.err != nil || got.delivery.Event.Seq != 1 || got.delivery.Event.AcceptedIndex != entry.Index {
		t.Fatalf("%+v", got)
	}
	if err := s.Grant(fanout.DeliveryBytes(got.delivery)); err != nil {
		t.Fatal(err)
	}
	d.success(draft("second"))
	got.delivery, got.err = s.Recv(ctx)
	if got.err != nil || got.delivery.Event.PrevSeq != 1 || got.delivery.Event.Seq != 2 {
		t.Fatalf("%+v", got)
	}
	if node.barriers.Load() != 1 {
		t.Fatalf("per-event Barrier: %d", node.barriers.Load())
	}
	t.Logf("committed_events=2 barriers=%d uncommitted_deliveries=0", node.barriers.Load())
}

func TestTailViewBoundary10To1001(t *testing.T) {
	d, source, _ := tailFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	old, err := source.Open(ctx, tailRequest())
	if err != nil {
		t.Fatal(err)
	}
	defer old.Close()
	for i := 0; i < 10; i++ {
		d.success(draft(fmt.Sprint(i)))
	}
	view := d.success(installCommand("tail-next", 1)).View
	if view.BoundarySeq != 10 {
		t.Fatal(view)
	}
	request := tailRequest()
	request.ViewEpoch = 2
	_, err = source.Open(ctx, request)
	assertTailCode(t, err, api.CodeNeedReplay)
	request.Cursor = 10
	next, err := source.Open(ctx, request)
	if err != nil {
		t.Fatal(err)
	}
	defer next.Close()
	for tick := uint64(0); tick < LeaseTicks; tick++ {
		d.success(Command{Kind: "tick", ExpectedTick: tick, ServerTimeMS: 100})
	}
	d.success(Command{Kind: "acquire", Room: "room", Owner: "next", RequestID: "next"})
	cmd := draft("after-view")
	cmd.Owner = "next"
	cmd.Accept.OwnerEpoch = 2
	d.success(cmd)
	for i := uint64(1); i <= 10; i++ {
		got, err := old.Recv(ctx)
		if err != nil || got.Event.Seq != i {
			t.Fatalf("old delivery=%+v err=%v", got, err)
		}
	}
	_, err = old.Recv(ctx)
	assertTailCode(t, err, api.CodeViewChanged)
	got, err := next.Recv(ctx)
	if err != nil || got.Event.Seq != 1001 || got.Event.PrevSeq != 10 || got.ViewEpoch != 2 {
		t.Fatalf("new delivery=%+v err=%v", got, err)
	}
	d.success(retireCommand("tail-first"))
	_, err = source.Open(ctx, tailRequest())
	assertTailCode(t, err, api.CodeViewChanged)
	t.Log("view boundary=10 next_seq=1001 prev_seq=10; old stream excludes new suffix")
}

func TestTailTargetsWorkerCreditAndSlowIsolation(t *testing.T) {
	d, source, _ := tailFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	request := tailRequest()
	request.Targets[0].EdgeBoot = "restarted"
	_, err := source.Open(ctx, request)
	assertTailCode(t, err, api.CodeViewChanged)
	request = tailRequest()
	request.WorkerID = "worker"
	request.WorkerBoot = "stale"
	_, err = source.Open(ctx, request)
	assertTailCode(t, err, api.CodeViewChanged)
	request = tailRequest()
	request.CreditBytes = 1<<20 + 1
	_, err = source.Open(ctx, request)
	assertTailCode(t, err, api.CodeInvalidConfig)
	slowRequest := tailRequest()
	slowRequest.CreditBytes = 1
	slow, err := source.Open(ctx, slowRequest)
	if err != nil {
		t.Fatal(err)
	}
	defer slow.Close()
	fast, err := source.Open(ctx, tailRequest())
	if err != nil {
		t.Fatal(err)
	}
	defer fast.Close()
	for i := 0; i < 3; i++ {
		d.success(draft(fmt.Sprint(i)))
		got, err := fast.Recv(ctx)
		if err != nil || got.Event.Seq != uint64(i+1) {
			t.Fatalf("%+v %v", got, err)
		}
		if err := fast.Grant(fanout.DeliveryBytes(got)); err != nil {
			t.Fatal(err)
		}
	}
	_, err = slow.Recv(ctx)
	assertTailCode(t, err, api.CodeNeedReplay)
	if err := fast.Grant(1); err == nil {
		t.Fatal("credit overflow accepted")
	}
}

func TestTailCloseWakesIdleReader(t *testing.T) {
	_, source, _ := tailFixture(t)
	s, err := source.Open(context.Background(), tailRequest())
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { _, err := s.Recv(context.Background()); done <- err }()
	s.Close()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("idle reader returned success")
		}
	case <-time.After(time.Second):
		t.Fatal("Close did not unblock Recv")
	}
}

func TestTailRestoreWakesIdleReader(t *testing.T) {
	d, source, _ := tailFixture(t)
	other, _, _ := tailFixture(t)
	other.success(draft("snapshot-only-tail"))
	index, data, err := other.f.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	s, err := source.Open(ctx, tailRequest())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	type result struct {
		delivery fanout.Delivery
		err      error
	}
	done := make(chan result, 1)
	go func() { got, err := s.Recv(ctx); done <- result{got, err} }()
	d.f.notifyMu.Lock()
	wake := d.f.committed
	d.f.notifyMu.Unlock()
	if err := d.f.Restore(index, data); err != nil {
		t.Fatal(err)
	}
	select {
	case <-wake:
	default:
		t.Fatal("Restore did not notify waiting streams")
	}
	got := <-done
	if got.err != nil || got.delivery.Event.Seq != 1 {
		t.Fatalf("snapshot tail not delivered: %+v", got)
	}
}
