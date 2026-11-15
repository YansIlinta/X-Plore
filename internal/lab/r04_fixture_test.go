package lab

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/YansIlinta/X-Plore/api"
	"github.com/YansIlinta/X-Plore/archive"
	"github.com/YansIlinta/X-Plore/internal/raft"
	"github.com/YansIlinta/X-Plore/internal/testevent"
	"github.com/YansIlinta/X-Plore/room"
)

type controlledHistory struct {
	base      *archive.MemoryHistoryStore
	entered   chan struct{}
	release   chan error
	pauseRead bool
}

func (h *controlledHistory) ApplyBatch(ctx context.Context, batch archive.ArchiveBatch) error {
	h.entered <- struct{}{}
	select {
	case err := <-h.release:
		if err != nil {
			return err
		}
		return h.base.ApplyBatch(ctx, batch)
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (h *controlledHistory) ReadPrefix(ctx context.Context, request archive.PrefixRequest) (archive.Prefix, error) {
	if h.pauseRead {
		<-ctx.Done()
		return archive.Prefix{}, ctx.Err()
	}
	return h.base.ReadPrefix(ctx, request)
}

func (h *controlledHistory) Checkpoint(ctx context.Context, assignment archive.Assignment) (archive.Checkpoint, error) {
	return h.base.Checkpoint(ctx, assignment)
}

func (h *controlledHistory) VerifyEvents(ctx context.Context, assignment archive.Assignment, position archive.SourcePosition, events []api.Event) error {
	return h.base.VerifyEvents(ctx, assignment, position, events)
}

type failAckLog struct {
	archive.EventLog
	fail bool
}

type recordingRaft struct {
	archive.ReplayRaft
	requests []api.ReadRangeRequest
	returned []int
}

func (r *recordingRaft) ReadRange(ctx context.Context, request api.ReadRangeRequest) (api.ReadRangeResult, error) {
	result, err := r.ReplayRaft.ReadRange(ctx, request)
	r.requests = append(r.requests, request)
	r.returned = append(r.returned, len(result.Events))
	return result, err
}

func (r *recordingRaft) reset() {
	r.requests = nil
	r.returned = nil
}

func (l *failAckLog) Ack(ctx context.Context, assignment archive.Assignment, through archive.SourcePosition) error {
	if l.fail {
		l.fail = false
		return errors.New("fixture broker ack paused")
	}
	return l.EventLog.Ack(ctx, assignment, through)
}

// 使用真实单成员Raft/WAL/FSM；EventLog和History均为内存fixture，不代表真实Kafka或SQL故障。
func TestR04CanonicalArchiveRecoveryFixture(t *testing.T) {
	dir := t.TempDir()
	fsm, err := room.Open(filepath.Join(dir, "room.db"), room.Config{GroupID: "r04"})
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
	runtime, err := raft.NewRuntime(raft.RuntimeConfig{Raft: raft.Config{ID: "1", Peers: []string{"1"}, ElectionTick: 3, HeartbeatTick: 1, Seed: 506}, WALPath: filepath.Join(dir, "wal"), TickInterval: time.Millisecond, Transport: transport, Apply: fsm.Apply, Snapshot: fsm.Snapshot, Restore: fsm.Restore})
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
		status, statusErr := runtime.Status(ctx)
		if statusErr != nil {
			t.Fatal(statusErr)
		}
		if status.Role == raft.Leader {
			break
		}
		time.Sleep(time.Millisecond)
	}
	authority := room.NewAuthority(runtime, fsm)
	if err := authority.RegisterScope(ctx, "lab-user", "lab", 100, "r04-scope"); err != nil {
		t.Fatal(err)
	}
	lease, err := authority.AcquireRoom(ctx, "room", "fixture-owner", "r04-acquire")
	if err != nil {
		t.Fatal(err)
	}
	requests := testevent.Requests(32, 506)
	for i := range requests {
		requests[i].OwnerEpoch = lease.Epoch
	}
	accepted := make([]api.Event, 0, len(requests))
	accept := func(request api.AppendRequest) api.Event {
		t.Helper()
		result, acceptErr := authority.Accept(ctx, "fixture-owner", request)
		if acceptErr != nil || result.Code != api.CodeAccepted || result.Event == nil {
			t.Fatalf("accept id=%s result=%+v err=%v", request.Key.ClientMsgID, result, acceptErr)
		}
		return *result.Event
	}
	for _, request := range requests[:16] {
		accepted = append(accepted, accept(request))
	}
	if err := testevent.CheckRequests(requests[:16], accepted); err != nil {
		t.Fatal(err)
	}

	eventLog := archive.NewMemoryEventLog()
	exporter := archive.Exporter{Source: authority, Log: eventLog, Engine: "memory", Stream: "r04-fixture", Partitions: 1, MaxBytes: 1 << 20}
	exported := make(chan struct {
		n   int
		err error
	}, 1)
	go func() {
		n, exportErr := exporter.Step(ctx)
		exported <- struct {
			n   int
			err error
		}{n, exportErr}
	}()
	var firstExport struct {
		n   int
		err error
	}
	select {
	case firstExport = <-exported:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if firstExport.err != nil || firstExport.n != 16 {
		t.Fatalf("first async export n=%d err=%v", firstExport.n, firstExport.err)
	}
	checkpoint, err := authority.Published(ctx)
	if err != nil || checkpoint.Through != accepted[15].AcceptedIndex {
		t.Fatalf("first publish checkpoint=%+v err=%v", checkpoint, err)
	}

	baseHistory := archive.NewMemoryHistoryStore()
	history := &controlledHistory{base: baseHistory, entered: make(chan struct{}, 1), release: make(chan error, 1)}
	baseLog := archive.EventLog(eventLog)
	flakyLog := &failAckLog{EventLog: baseLog, fail: true}
	worker := archive.Worker{Log: flakyLog, History: history, Assignment: archive.Assignment{Consumer: "archive", Source: archive.Source{Engine: "memory", Stream: "r04-fixture", Shard: "0"}, Generation: 1}, MaxBytes: 1 << 20}
	worked := make(chan struct {
		n   int
		err error
	}, 1)
	go func() {
		n, workerErr := worker.Step(ctx)
		worked <- struct {
			n   int
			err error
		}{n, workerErr}
	}()
	select {
	case <-history.entered:
	case early := <-worked:
		t.Fatalf("worker stopped before controlled history boundary n=%d err=%v", early.n, early.err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}

	// 物化明确卡在内存fixture的ApplyBatch边界；接纳仍独立完成，不靠等待时长推断进度。
	for _, request := range requests[16:] {
		accepted = append(accepted, accept(request))
	}
	if err := testevent.CheckRequests(requests, accepted); err != nil {
		t.Fatal(err)
	}
	recordedRaft := &recordingRaft{ReplayRaft: authority}
	history.pauseRead = true
	pausedReplay, err := (archive.Replay{History: history, Raft: recordedRaft}).ReadRange(ctx, api.ReadRangeRequest{Room: "room", MaxBytes: 1 << 20})
	history.pauseRead = false
	if err != nil || !pausedReplay.Complete {
		t.Fatalf("paused memory history fallback=%+v err=%v", pausedReplay, err)
	}
	if err := testevent.Check(accepted, pausedReplay.Events); err != nil {
		t.Fatal(err)
	}
	if len(recordedRaft.requests) != 1 || recordedRaft.requests[0].AfterSeq != 0 || recordedRaft.returned[0] != 32 {
		t.Fatalf("paused history raft fallback requests=%+v returned=%v", recordedRaft.requests, recordedRaft.returned)
	}
	recordedRaft.reset()
	history.release <- errors.New("fixture history paused")
	var firstWork struct {
		n   int
		err error
	}
	select {
	case firstWork = <-worked:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if firstWork.err == nil || firstWork.n != 0 {
		t.Fatalf("paused history reported success n=%d err=%v", firstWork.n, firstWork.err)
	}

	// 第一次恢复先制造“History已提交、broker ACK未提交”，随后由Worker核验原事件再确认。
	go func() {
		n, workerErr := worker.Step(ctx)
		worked <- struct {
			n   int
			err error
		}{n, workerErr}
	}()
	select {
	case <-history.entered:
	case early := <-worked:
		t.Fatalf("worker stopped before recovery history boundary n=%d err=%v", early.n, early.err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	history.release <- nil
	var commitBeforeAck struct {
		n   int
		err error
	}
	select {
	case commitBeforeAck = <-worked:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if commitBeforeAck.err == nil || commitBeforeAck.n != 0 {
		t.Fatalf("broker ack fault reported success n=%d err=%v", commitBeforeAck.n, commitBeforeAck.err)
	}
	if n, err := worker.Step(ctx); err != nil || n != 16 {
		t.Fatalf("commit-before-ack recovery n=%d err=%v", n, err)
	}
	dbPrefix, err := baseHistory.ReadPrefix(ctx, archive.PrefixRequest{Room: "room", UntilSeq: accepted[15].Seq, MaxBytes: 1 << 20})
	if err != nil || !dbPrefix.Complete || dbPrefix.Visible != accepted[15].Seq {
		t.Fatalf("history prefix=%+v err=%v", dbPrefix, err)
	}
	if err := testevent.Check(accepted[:16], dbPrefix.Events); err != nil {
		t.Fatal(err)
	}

	// 此时History只有前缀16条，Raft保留后缀16条，必须拼成同一规范集合。
	replay := archive.Replay{History: baseHistory, Raft: recordedRaft}
	partialReplay, err := replay.ReadRange(ctx, api.ReadRangeRequest{Room: "room", MaxBytes: 1 << 20})
	if err != nil || !partialReplay.Complete {
		t.Fatalf("prefix+suffix replay=%+v err=%v", partialReplay, err)
	}
	if err := testevent.Check(accepted, partialReplay.Events); err != nil {
		t.Fatal(err)
	}
	if len(recordedRaft.requests) != 1 || recordedRaft.requests[0].AfterSeq != accepted[15].Seq || recordedRaft.returned[0] != 16 {
		t.Fatalf("prefix replay raft suffix requests=%+v returned=%v", recordedRaft.requests, recordedRaft.returned)
	}
	recordedRaft.reset()

	go func() {
		n, exportErr := exporter.Step(ctx)
		exported <- struct {
			n   int
			err error
		}{n, exportErr}
	}()
	var secondExport struct {
		n   int
		err error
	}
	select {
	case secondExport = <-exported:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if secondExport.err != nil || secondExport.n != 16 {
		t.Fatalf("second async export n=%d err=%v", secondExport.n, secondExport.err)
	}
	steadyWorker := worker
	steadyWorker.History = baseHistory
	if n, err := steadyWorker.Step(ctx); err != nil || n != 16 {
		t.Fatalf("second worker n=%d err=%v", n, err)
	}
	dbAll, err := baseHistory.ReadPrefix(ctx, archive.PrefixRequest{Room: "room", UntilSeq: accepted[31].Seq, MaxBytes: 1 << 20})
	if err != nil || !dbAll.Complete || dbAll.Visible != accepted[31].Seq {
		t.Fatalf("full history=%+v err=%v", dbAll, err)
	}
	if err := testevent.Check(accepted, dbAll.Events); err != nil {
		t.Fatal(err)
	}
	fullReplay, err := replay.ReadRange(ctx, api.ReadRangeRequest{Room: "room", MaxBytes: 1 << 20})
	if err != nil || !fullReplay.Complete {
		t.Fatalf("full history replay=%+v err=%v", fullReplay, err)
	}
	if err := testevent.Check(accepted, fullReplay.Events); err != nil {
		t.Fatal(err)
	}
	if len(recordedRaft.requests) != 0 {
		t.Fatalf("full history replay unexpectedly read raft range: requests=%+v returned=%v", recordedRaft.requests, recordedRaft.returned)
	}

	for i, request := range requests {
		retried := accept(request)
		if err := testevent.Check([]api.Event{accepted[i]}, []api.Event{retried}); err != nil {
			t.Fatalf("lost ACK retry id=%s: %v", request.Key.ClientMsgID, err)
		}
	}
	retained, err := authority.ListCommitted(ctx, 0, 500)
	if err != nil || len(retained) != len(requests) {
		t.Fatalf("retry accepted duplicates count=%d err=%v", len(retained), err)
	}
	got := make([]api.Event, len(retained))
	for i := range retained {
		got[i] = *retained[i]
	}
	if err := testevent.Check(accepted, got); err != nil {
		t.Fatal(err)
	}
	if err := testevent.CheckRequests(requests, got); err != nil {
		t.Fatal(err)
	}
	canonicalJSON, err := json.Marshal(got)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("canonical_ack_json=%s", canonicalJSON)
	finalCheckpoint, err := authority.Published(ctx)
	if err != nil || finalCheckpoint.Through != accepted[31].AcceptedIndex {
		t.Fatalf("final publish checkpoint=%+v err=%v", finalCheckpoint, err)
	}
	t.Logf("seed=506 operations=32 retries=32 accepted=32 history=%d replay=%d db_prefix=%d raft_suffix=%d db_visible=%d published=%d archive_fixture=true", len(dbAll.Events), len(fullReplay.Events), len(dbPrefix.Events), len(accepted)-len(dbPrefix.Events), dbAll.Visible, finalCheckpoint.Through)
}

func TestR04CanonicalNegativeControls(t *testing.T) {
	requests := testevent.Requests(3, 506)
	events := canonicalControlEvents(requests)
	if err := testevent.Check(events, events); err != nil {
		t.Fatalf("valid canonical control failed: %v", err)
	}
	if err := testevent.CheckRequests(requests, events); err != nil {
		t.Fatalf("valid request control failed: %v", err)
	}
	tests := map[string]func() error{
		"missing": func() error { return testevent.Check(events, events[:2]) },
		"duplicate": func() error {
			bad := append([]api.Event(nil), events...)
			bad[2] = bad[1]
			return testevent.Check(events, bad)
		},
		"prev": func() error {
			bad := append([]api.Event(nil), events...)
			bad[2].PrevSeq = 0
			return testevent.Check(events, bad)
		},
		"hash": func() error {
			bad := append([]api.Event(nil), events...)
			bad[1].PayloadHash = "changed"
			return testevent.CheckRequests(requests, bad)
		},
	}
	for name, check := range tests {
		t.Run(name, func(t *testing.T) {
			if err := check(); err == nil {
				t.Fatal("negative control was accepted")
			}
		})
	}
}

func TestR04NegativeEntrypoint(t *testing.T) {
	mode := os.Getenv("XPLORE_R04_NEGATIVE")
	if mode == "" {
		return
	}
	requests := testevent.Requests(3, 506)
	events := canonicalControlEvents(requests)
	var err error
	switch mode {
	case "missing":
		err = testevent.Check(events, events[:2])
	case "duplicate":
		events[2] = events[1]
		err = testevent.Check(events, events)
	case "prev":
		events[2].PrevSeq = 0
		err = testevent.Check(events, events)
	default:
		t.Fatalf("unknown XPLORE_R04_NEGATIVE=%q", mode)
	}
	if err != nil {
		// 外层验收以非零退出和此定位错误证明污染确实被checker拒绝。
		t.Fatalf("injected negative mode=%s: %v", mode, err)
	}
}

func canonicalControlEvents(requests []api.AppendRequest) []api.Event {
	events := make([]api.Event, len(requests))
	previous := uint64(40)
	for i, request := range requests {
		seq := previous + uint64(i+1)
		events[i] = api.Event{Room: request.Key.Room, Seq: seq, PrevSeq: previous, GroupID: "control", AcceptedIndex: uint64(i + 1), OwnerEpoch: 1, Key: request.Key, Body: append([]byte(nil), request.Body...)}
		previous = seq
	}
	for i := range events {
		events[i].OriginalHash = room.PayloadHash(requests[i].OriginalBody, requests[i].OffsetMS)
		events[i].PayloadHash = room.PayloadHash(requests[i].Body, requests[i].OffsetMS)
	}
	return events
}
