package lab

import (
	"context"
	"fmt"
	"net"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/YansIlinta/X-Plore/api"
	"github.com/YansIlinta/X-Plore/archive"
	"github.com/YansIlinta/X-Plore/internal/raft"
	"github.com/YansIlinta/X-Plore/room"
)

// 使用真实单成员Raft/WAL/FSM；EventLog和History明确为内存工装。
func TestR03RaftArchiveReplayFixture(t *testing.T) {
	dir := t.TempDir()
	fsm, err := room.Open(filepath.Join(dir, "room.db"), room.Config{GroupID: "r03"})
	if err != nil {
		t.Fatal(err)
	}
	defer fsm.Close()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	transport, err := raft.NewTransport("1", map[string]string{"1": listener.Addr().String()}, listener)
	if err != nil {
		t.Fatal(err)
	}
	runtime, err := raft.NewRuntime(raft.RuntimeConfig{Raft: raft.Config{ID: "1", Peers: []string{"1"}, ElectionTick: 3, HeartbeatTick: 1, Seed: 505}, WALPath: filepath.Join(dir, "wal"), TickInterval: time.Millisecond, Transport: transport, Apply: fsm.Apply, Snapshot: fsm.Snapshot, Restore: fsm.Restore})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	done := make(chan error, 1)
	go func() { done <- runtime.Run(ctx) }()
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()
	for {
		state, err := runtime.Status(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if state.Role == raft.Leader {
			break
		}
		time.Sleep(time.Millisecond)
	}
	authority := room.NewAuthority(runtime, fsm)
	if err := authority.RegisterScope(ctx, "u", "s", 100, "scope"); err != nil {
		t.Fatal(err)
	}
	lease, err := authority.AcquireRoom(ctx, "room", "owner", "acquire")
	if err != nil {
		t.Fatal(err)
	}
	accepted := make([]api.Event, 0, 3)
	appendEvent := func(i int) {
		t.Helper()
		body := []byte(fmt.Sprint(i))
		result, err := authority.Accept(ctx, "owner", api.AppendRequest{Key: api.BusinessKey{Room: "room", UID: "u", Scope: "s", ClientMsgID: fmt.Sprint(i)}, OriginalBody: body, Body: body, OwnerEpoch: lease.Epoch})
		if err != nil {
			t.Fatal(err)
		}
		accepted = append(accepted, *result.Event)
	}
	appendEvent(1)
	appendEvent(2)
	eventLog := archive.NewMemoryEventLog()
	history := archive.NewMemoryHistoryStore()
	exporter := archive.Exporter{Source: authority, Log: eventLog, Engine: "memory", Stream: "fixture", Partitions: 1, MaxBytes: 1 << 20}
	if n, err := exporter.Step(ctx); err != nil || n != 2 {
		t.Fatalf("export n=%d err=%v", n, err)
	}
	worker := archive.Worker{Log: eventLog, History: history, Assignment: archive.Assignment{Consumer: "archive", Source: archive.Source{Engine: "memory", Stream: "fixture", Shard: "0"}, Generation: 1}, MaxBytes: 1 << 20}
	if n, err := worker.Step(ctx); err != nil || n != 2 {
		t.Fatalf("worker n=%d err=%v", n, err)
	}
	appendEvent(3)
	// 第三条只留在Raft，使DB截点固定在第二条，实际触发两源拼接。
	replay := archive.Replay{History: history, Raft: authority}
	got, err := replay.ReadRange(ctx, api.ReadRangeRequest{Room: "room", MaxBytes: 1 << 20})
	if err != nil || !got.Complete || !reflect.DeepEqual(got.Events, accepted) {
		t.Fatalf("two-source replay=%+v err=%v", got, err)
	}
	checkpoint, err := authority.Published(ctx)
	if err != nil || checkpoint.Through != accepted[1].AcceptedIndex {
		t.Fatalf("published=%+v err=%v", checkpoint, err)
	}
	retained, err := authority.ListCommitted(ctx, 0, 500)
	if err != nil || len(retained) != 3 {
		t.Fatalf("Kafka confirmation removed bodies: %d %v", len(retained), err)
	}
	t.Log("seed=505 fixed scenario; actual Raft/FSM accepted=3, memory EventLog=2, memory History=2, Replay=3; original canonical set preserved; no GC")
}
