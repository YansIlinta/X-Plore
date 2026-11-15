package room

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"math/rand"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/YansIlinta/X-Plore/api"
	"github.com/YansIlinta/X-Plore/fanout"
	"github.com/YansIlinta/X-Plore/internal/raft"
	bolt "go.etcd.io/bbolt"
)

type directFSM struct {
	f     *FSM
	index uint64
	t     *testing.T
}

func newDirect(t *testing.T) *directFSM {
	t.Helper()
	f, err := Open(filepath.Join(t.TempDir(), "fsm.db"), Config{GroupID: "group"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := f.Close(); err != nil {
			t.Error(err)
		}
	})
	return &directFSM{f: f, t: t}
}
func (d *directFSM) apply(cmd Command) ApplyResult {
	d.t.Helper()
	d.index++
	data, err := Encode(cmd)
	if err != nil {
		d.t.Fatal(err)
	}
	if err = d.f.Apply(raft.Entry{Index: d.index, Term: 1, Type: raft.EntryCommand, Command: data}); err != nil {
		d.t.Fatal(err)
	}
	result, err := d.f.Result(d.index)
	if err != nil {
		d.t.Fatal(err)
	}
	return result
}
func (d *directFSM) success(cmd Command) ApplyResult {
	d.t.Helper()
	r := d.apply(cmd)
	if r.Error != nil {
		d.t.Fatal(r.Error)
	}
	return r
}
func setupDirect(d *directFSM) {
	d.success(Command{Kind: "scope", UID: "uid", ScopeID: "scope", ExpiresTick: 100, RequestID: "scope"})
	d.success(Command{Kind: "acquire", Room: "room", Owner: "owner", RequestID: "acquire"})
}
func draft(id string) Command {
	return Command{Kind: "accept", Owner: "owner", Accept: &api.AppendRequest{Key: api.BusinessKey{Room: "room", UID: "uid", Scope: "scope", ClientMsgID: id}, OriginalBody: []byte("original"), Body: []byte("filtered"), OffsetMS: 10, OwnerEpoch: 1}}
}
func requireCode(t *testing.T, r ApplyResult, code api.Code) {
	t.Helper()
	if r.Error == nil || r.Error.Code != code {
		t.Fatalf("got %+v want %s", r, code)
	}
}
func testPlan(id string, base uint64) fanout.CandidatePlan {
	return fanout.CandidatePlan{PlanID: id, BaseViewEpoch: base, MembershipRevision: base + 1, WorkerBootIDs: []string{"worker-boot"}, Snapshot: fanout.TargetSnapshot{MembershipRevision: base + 1, Targets: []fanout.Target{{EdgeID: "edge", EdgeBoot: "edge-boot", Lane: 0}}}, Arcs: []fanout.Arc{{ArcID: "arc", Start: 0, Length: 1, WorkerID: "worker", WorkerBoot: "worker-boot"}}}
}
func installCommand(id string, base uint64) Command {
	p := testPlan(id, base)
	return Command{Kind: "install_view", Room: "room", ExpectedView: base, Plan: &p}
}
func retireCommand(id string) Command {
	return Command{Kind: "retire_view", Room: "room", PlanID: id, RetiredTargets: []RetiredTarget{{Target: fanout.Target{EdgeID: "edge", EdgeBoot: "edge-boot", Lane: 0}, Stopped: true}}}
}

func TestFSMRetryPreservesCanonicalEvent(t *testing.T) {
	d := newDirect(t)
	setupDirect(d)
	first := d.success(draft("one")).Accepted
	for i := 0; i < 20; i++ {
		cmd := draft("one")
		cmd.Owner = "restarted"
		cmd.Accept.OwnerEpoch = 19
		cmd.Accept.Body = []byte("different filter")
		got := d.success(cmd).Accepted
		if !reflect.DeepEqual(first, got) {
			t.Fatalf("retry changed result: %+v vs %+v", first, got)
		}
	}
	for _, hash := range []string{first.Event.OriginalHash, first.Event.PayloadHash} {
		decoded, err := base64.StdEncoding.DecodeString(hash)
		if err != nil || len(decoded) != 32 {
			t.Fatalf("hash=%q err=%v", hash, err)
		}
	}
	conflict := draft("one")
	conflict.Accept.OriginalBody = []byte("different original")
	requireCode(t, d.apply(conflict), api.CodeConflict)
	conflict = draft("one")
	conflict.Accept.OffsetMS++
	requireCode(t, d.apply(conflict), api.CodeConflict)
	events, err := d.f.ListCommitted(0, 500)
	if err != nil || len(events) != 1 || events[0].Seq != 1 || events[0].GroupID != "group" {
		t.Fatalf("events=%+v err=%v", events, err)
	}
	events[0].Body[0] = 'x'
	again, err := d.f.GetStatus(draft("one").Accept.Key)
	if err != nil || !reflect.DeepEqual(first, again) {
		t.Fatalf("read leaked mutable data: %+v %v", again, err)
	}
}
func TestFSMTakeoverSkipsUnusedBlock(t *testing.T) {
	d := newDirect(t)
	setupDirect(d)
	for i := 0; i < 10; i++ {
		d.success(draft(fmt.Sprint(i)))
	}
	for tick := uint64(0); tick < LeaseTicks; tick++ {
		d.success(Command{Kind: "tick", ExpectedTick: tick, ServerTimeMS: 100})
	}
	lease := d.success(Command{Kind: "acquire", Room: "room", Owner: "next", RequestID: "next"}).Lease
	if lease.Epoch != 2 {
		t.Fatal(lease)
	}
	requireCode(t, d.apply(draft("old")), api.CodeNotOwner)
	old := d.success(draft("0")).Accepted
	if old.Event.Seq != 1 || old.Event.OwnerEpoch != 1 {
		t.Fatal(old)
	}
	cmd := draft("new")
	cmd.Owner = "next"
	cmd.Accept.OwnerEpoch = 2
	got := d.success(cmd).Accepted.Event
	if got.Seq != 1001 || got.PrevSeq != 10 || got.AcceptedAt != 100 {
		t.Fatal(got)
	}
	oldLease := d.success(Command{Kind: "acquire", Room: "room", Owner: "owner", RequestID: "acquire"}).Lease
	room, err := d.f.ReadRoom("room")
	if err != nil || oldLease.Epoch != 1 || room.Epoch != 2 || room.NextSeq != 1002 {
		t.Fatalf("old=%+v room=%+v err=%v", oldLease, room, err)
	}
	r, err := d.f.ReadRange(api.ReadRangeRequest{Room: "room", AfterSeq: 10, UntilSeq: 1001, MaxBytes: 4096})
	if err != nil || !r.Complete || len(r.Events) != 1 || r.Events[0].PrevSeq != 10 {
		t.Fatalf("range=%+v err=%v", r, err)
	}
}
func TestFSMTickScopeControlAndCapacity(t *testing.T) {
	d := newDirect(t)
	setupDirect(d)
	b := d.success(Command{Kind: "alloc", Room: "room", Owner: "owner", Epoch: 1, RequestID: "alloc"}).Block
	if b.Lo != 1 || b.Hi != 1000 {
		t.Fatal(b)
	}
	d.success(Command{Kind: "tick", ExpectedTick: 0, ServerTimeMS: 200})
	d.success(Command{Kind: "tick", ExpectedTick: 0, ServerTimeMS: 999})
	requireCode(t, d.apply(Command{Kind: "tick", ExpectedTick: 1, ServerTimeMS: 199}), api.CodeUnavailable)
	clock, err := d.f.Clock()
	if err != nil || clock.Tick != 1 || clock.ServerTimeMS != 200 {
		t.Fatalf("clock=%+v err=%v", clock, err)
	}
	renew := Command{Kind: "renew", Room: "room", Owner: "owner", Epoch: 1, RequestID: "renew"}
	first := d.success(renew).Lease
	d.success(Command{Kind: "tick", ExpectedTick: 1, ServerTimeMS: 201})
	again := d.success(renew).Lease
	if *first != *again {
		t.Fatalf("renew changed: %+v %+v", first, again)
	}
	requireCode(t, d.apply(Command{Kind: "alloc", Room: "room", Owner: "owner", Epoch: 1, RequestID: "renew"}), api.CodeConflict)
	requireCode(t, d.apply(Command{Kind: "scope", UID: "uid", ScopeID: "scope", ExpiresTick: 200, RequestID: "extend"}), api.CodeConflict)
	d.success(Command{Kind: "scope", UID: "uid", ScopeID: "short", ExpiresTick: 3, RequestID: "short"})
	cmd := draft("short")
	cmd.Accept.Key.Scope = "short"
	accepted := d.success(cmd).Accepted
	d.success(Command{Kind: "tick", ExpectedTick: 2, ServerTimeMS: 202})
	requireCode(t, d.apply(cmd), api.CodeScopeExpired)
	status, err := d.f.GetStatus(cmd.Accept.Key)
	if err != nil || !reflect.DeepEqual(accepted, status) {
		t.Fatalf("status=%+v err=%v", status, err)
	}
	// 临界状态直接写入，避免只为容量边界制造数千条日志。
	if err := d.f.db.Update(func(tx *bolt.Tx) error {
		return put(tx, metaBucket, capacityKey, capacityState{Events: MaxEvents, PayloadBytes: 1})
	}); err != nil {
		t.Fatal(err)
	}
	requireCode(t, d.apply(draft("full")), api.CodeBusy)
	state, err := d.f.ReadRoom("room")
	if err != nil || state.LastAcceptedSeq != 1 || state.NextSeq != 2 {
		t.Fatalf("state=%+v err=%v", state, err)
	}
}
func TestFSMViewOrderBoundaryRetirement(t *testing.T) {
	d := newDirect(t)
	setupDirect(d)
	v1 := d.success(installCommand("plan1", 0)).View
	first := d.success(draft("first")).Accepted.Event
	v2 := d.success(installCommand("plan2", 1)).View
	if v1.BoundarySeq != 0 || v2.BoundarySeq != 1 || !(v1.InstallIndex < first.AcceptedIndex && first.AcceptedIndex < v2.InstallIndex) {
		t.Fatalf("v1=%+v event=%+v v2=%+v", v1, first, v2)
	}
	second := d.success(draft("second")).Accepted.Event
	if first.AcceptViewEpoch != 1 || second.AcceptViewEpoch != 2 || second.PrevSeq != 1 {
		t.Fatalf("first=%+v second=%+v", first, second)
	}
	again := d.success(installCommand("plan1", 0)).View
	if !reflect.DeepEqual(v1, again) {
		t.Fatalf("retry changed plan: %+v", again)
	}
	changed := installCommand("plan1", 0)
	changed.Plan.CostEstimate = 1
	requireCode(t, d.apply(changed), api.CodeConflict)
	requireCode(t, d.apply(installCommand("plan3", 2)), api.CodeBusy)
	requireCode(t, d.apply(retireCommand("plan2")), api.CodeBusy)
	bad := retireCommand("plan1")
	bad.RetiredTargets = nil
	requireCode(t, d.apply(bad), api.CodeUnavailable)
	d.success(retireCommand("plan1"))
	d.success(retireCommand("plan1"))
	v3 := d.success(installCommand("plan3", 2)).View
	d.success(retireCommand("plan2"))
	v4 := d.success(installCommand("plan4", 3)).View
	if v3.BoundarySeq != 2 || v4.BoundarySeq != 2 || v3.InstallIndex >= v4.InstallIndex {
		t.Fatalf("empty intervals: v3=%+v v4=%+v", v3, v4)
	}
	events, err := d.f.ListCommitted(0, 500)
	if err != nil || len(events) != 2 {
		t.Fatalf("retire deleted body: %v %v", events, err)
	}
	record, err := d.f.ViewStatus("room", "plan1")
	if err != nil || !record.Retired || !reflect.DeepEqual(record.View, *v1) {
		t.Fatalf("record=%+v err=%v", record, err)
	}
}
func TestFSMRejectIncompletePlan(t *testing.T) {
	cases := map[string]func(*fanout.CandidatePlan){
		"missing target": func(p *fanout.CandidatePlan) { p.Arcs = nil },
		"overlap":        func(p *fanout.CandidatePlan) { a := p.Arcs[0]; a.ArcID = "second"; p.Arcs = append(p.Arcs, a) },
		"wrong boot":     func(p *fanout.CandidatePlan) { p.Arcs[0].WorkerBoot = "wrong" },
		"duplicate target": func(p *fanout.CandidatePlan) {
			p.Snapshot.Targets = append(p.Snapshot.Targets, p.Snapshot.Targets[0])
			p.Arcs[0].Length = 2
		},
		"revision": func(p *fanout.CandidatePlan) { p.MembershipRevision++ },
		"head":     func(p *fanout.CandidatePlan) { p.HeadIndex = 1 },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			d := newDirect(t)
			cmd := installCommand("bad", 0)
			mutate(cmd.Plan)
			requireCode(t, d.apply(cmd), api.CodeUnavailable)
			s, err := d.f.ReadRoom("room")
			if err != nil || s.CurrentView != nil {
				t.Fatalf("state=%+v err=%v", s, err)
			}
		})
	}
}
func TestFSMAtomicRollbackAndReplay(t *testing.T) {
	d := newDirect(t)
	setupDirect(d)
	interrupted := errors.New("transaction interrupted before commit")
	err := d.f.db.Update(func(tx *bolt.Tx) error {
		result, err := applyCommand(tx, d.index+1, draft("rollback"))
		if err != nil {
			return err
		}
		if result.Error != nil {
			return result.Error
		}
		if err = put(tx, resultsBucket, indexKey(d.index+1), result); err != nil {
			return err
		}
		if err = tx.Bucket(metaBucket).Put(appliedKey, indexKey(d.index+1)); err != nil {
			return err
		}
		return interrupted
	})
	if !errors.Is(err, interrupted) {
		t.Fatal(err)
	}
	if _, err = d.f.GetStatus(draft("rollback").Accept.Key); !errors.Is(err, ErrNotFound) {
		t.Fatal(err)
	}
	if _, err = d.f.Result(d.index + 1); !errors.Is(err, ErrNotFound) {
		t.Fatal(err)
	}
	head, err := d.f.ReadHead("room")
	if err != nil || head.Accepted != 0 || head.MinAvailable != 0 {
		t.Fatalf("head=%+v err=%v", head, err)
	}
	if err = d.f.Apply(raft.Entry{Index: d.index + 2, Type: raft.EntryBarrier}); err == nil {
		t.Fatal("gap applied")
	}
	if err = d.f.Apply(raft.Entry{Index: d.index + 1, Type: raft.EntryCommand, Command: []byte("broken")}); err == nil {
		t.Fatal("malformed command applied")
	}
	last, err := d.f.Applied()
	if err != nil || last != d.index {
		t.Fatalf("applied=%d err=%v", last, err)
	}
	event := d.success(draft("rollback")).Accepted.Event
	if event.Seq != 1 || event.PrevSeq != 0 {
		t.Fatal(event)
	}
	if err = d.f.Apply(raft.Entry{Index: d.index, Type: raft.EntryCommand, Command: []byte("ignored replay")}); err != nil {
		t.Fatal(err)
	}
}

// 独立期望只保存首次 key、seq 和 view，不调用 FSM 的分配或 hash 实现。
func TestFSMDeterministicModel(t *testing.T) {
	for seed := int64(1); seed <= 4; seed++ {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			d := newDirect(t)
			setupDirect(d)
			rng := rand.New(rand.NewSource(seed))
			canonical := map[string]api.Event{}
			var seq, view uint64
			var previousPlan, currentPlan string
			for op := 0; op < 40; op++ {
				if op%9 == 0 {
					if previousPlan != "" {
						d.success(retireCommand(previousPlan))
					}
					p := fmt.Sprintf("p%d", op)
					v := d.success(installCommand(p, view)).View
					if v.BoundarySeq != seq || v.ViewEpoch != view+1 || v.InstallIndex != d.index {
						t.Fatalf("seed=%d op=%d view=%+v seq=%d", seed, op, v, seq)
					}
					previousPlan, currentPlan = currentPlan, p
					view++
					continue
				}
				id := fmt.Sprint(rng.Intn(10))
				cmd := draft(id)
				old, exists := canonical[id]
				conflict := exists && rng.Intn(3) == 0
				if conflict {
					cmd.Accept.OriginalBody = []byte("conflict")
				}
				if exists && !conflict {
					cmd.Accept.Body = []byte("new filter")
				}
				result := d.apply(cmd)
				if conflict {
					requireCode(t, result, api.CodeConflict)
					continue
				}
				if result.Error != nil {
					t.Fatal(result.Error)
				}
				event := *result.Accepted.Event
				if exists {
					if !reflect.DeepEqual(old, event) {
						t.Fatalf("seed=%d op=%d retry changed", seed, op)
					}
				} else {
					if event.Seq != seq+1 || event.PrevSeq != seq || event.AcceptViewEpoch != view || event.AcceptedIndex != d.index {
						t.Fatalf("seed=%d op=%d event=%+v seq=%d view=%d", seed, op, event, seq, view)
					}
					seq++
					canonical[id] = event
				}
			}
			events, err := d.f.ListCommitted(0, 500)
			if err != nil || len(events) != len(canonical) {
				t.Fatalf("seed=%d events=%d expected=%d err=%v", seed, len(events), len(canonical), err)
			}
			t.Logf("seed=%d operations=40 unique_events=%d final_view=%d", seed, len(canonical), view)
		})
	}
}

type barrierFailure struct{ err error }

func (b barrierFailure) Propose(context.Context, []byte, string) (uint64, error) { return 0, b.err }
func (b barrierFailure) Barrier(context.Context) (uint64, error)                 { return 0, b.err }
func TestAuthorityCannotReadWithoutBarrier(t *testing.T) {
	d := newDirect(t)
	setupDirect(d)
	d.success(draft("one"))
	denied := errors.New("no majority")
	a := NewAuthority(barrierFailure{denied}, d.f)
	if _, err := a.GetStatus(context.Background(), draft("one").Accept.Key); !errors.Is(err, denied) {
		t.Fatal(err)
	}
	if _, err := a.ReadHead(context.Background(), "room"); !errors.Is(err, denied) {
		t.Fatal(err)
	}
	if _, err := a.ViewStatus(context.Background(), "room", "p"); !errors.Is(err, denied) {
		t.Fatal(err)
	}
	if result, err := a.Accept(context.Background(), "owner", *draft("one").Accept); !errors.Is(err, denied) || result != nil {
		t.Fatalf("result=%+v err=%v", result, err)
	}
}

func TestFSMEmptyBytesTimestampAndHoleCursor(t *testing.T) {
	d := newDirect(t)
	setupDirect(d)
	cmd := draft("empty")
	cmd.Accept.OriginalBody = nil
	cmd.Accept.Body = nil
	cmd.ServerTimeMS = 123
	first := d.success(cmd).Accepted
	cmd.Accept.OriginalBody = []byte{}
	cmd.Accept.Body = []byte{}
	cmd.ServerTimeMS = 999
	again := d.success(cmd).Accepted
	if !reflect.DeepEqual(first, again) || first.Event.AcceptedAt != 123 {
		t.Fatalf("empty retry changed canonical event: %+v %+v", first, again)
	}
	c, err := d.f.Clock()
	if err != nil || c.ServerTimeMS != 123 {
		t.Fatalf("clock=%+v err=%v", c, err)
	}
	for tick := uint64(0); tick < LeaseTicks; tick++ {
		d.success(Command{Kind: "tick", ExpectedTick: tick, ServerTimeMS: 123})
	}
	d.success(Command{Kind: "acquire", Room: "room", Owner: "next", RequestID: "next"})
	cmd = draft("next")
	cmd.Owner = "next"
	cmd.Accept.OwnerEpoch = 2
	cmd.ServerTimeMS = 100
	next := d.success(cmd).Accepted.Event
	if next.Seq != 1001 || next.PrevSeq != 1 || next.AcceptedAt != 123 {
		t.Fatal(next)
	}
	for _, bounds := range [][2]uint64{{500, 500}, {0, 500}, {500, 1001}} {
		_, err := d.f.ReadRange(api.ReadRangeRequest{Room: "room", AfterSeq: bounds[0], UntilSeq: bounds[1], MaxBytes: 4096})
		var status *Error
		if !errors.As(err, &status) || status.Code != api.CodeNeedReplay {
			t.Fatalf("bounds=%v err=%v", bounds, err)
		}
	}
	pending, err := d.f.ReadRange(api.ReadRangeRequest{Room: "room", AfterSeq: 1001, UntilSeq: 1002, MaxBytes: 4096})
	if err != nil || !pending.Pending || pending.Complete {
		t.Fatalf("pending=%+v err=%v", pending, err)
	}
}
