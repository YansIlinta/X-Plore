package archive

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/YansIlinta/X-Plore/api"
)

type replayHistory struct {
	prefix Prefix
	err    error
	calls  int
	block  bool
}

func (*replayHistory) ApplyBatch(context.Context, ArchiveBatch) error { return nil }
func (*replayHistory) Checkpoint(context.Context, Assignment) (Checkpoint, error) {
	return Checkpoint{}, nil
}
func (h *replayHistory) ReadPrefix(ctx context.Context, _ PrefixRequest) (Prefix, error) {
	h.calls++
	if h.block {
		<-ctx.Done()
		return Prefix{}, ctx.Err()
	}
	return h.prefix, h.err
}

type replayRaft struct {
	head       api.ReadHead
	events     []api.Event
	rangeErr   error
	headCalls  int
	rangeCalls int
}

func (r *replayRaft) ReadHead(context.Context, string) (api.ReadHead, error) {
	r.headCalls++
	return r.head, nil
}
func (r *replayRaft) ReadRange(ctx context.Context, req api.ReadRangeRequest) (api.ReadRangeResult, error) {
	r.rangeCalls++
	if err := ctx.Err(); err != nil {
		return api.ReadRangeResult{}, err
	}
	if r.rangeErr != nil {
		return api.ReadRangeResult{}, r.rangeErr
	}
	out := api.ReadRangeResult{NextCursor: api.Cursor{Room: req.Room, Seq: req.AfterSeq}, UntilSeq: req.UntilSeq}
	var used uint64
	for _, e := range r.events {
		if e.Seq <= req.AfterSeq || e.Seq > req.UntilSeq {
			continue
		}
		if e.PrevSeq != out.NextCursor.Seq {
			return api.ReadRangeResult{}, &api.StatusError{Code: api.CodeNeedReplay}
		}
		encoded, _ := EventBytes(e)
		if used+uint64(len(encoded)) > req.MaxBytes {
			if len(out.Events) == 0 {
				return api.ReadRangeResult{}, &api.StatusError{Code: api.CodeBusy}
			}
			break
		}
		used += uint64(len(encoded))
		out.Events = append(out.Events, e)
		out.NextCursor.Seq = e.Seq
	}
	out.Complete = out.NextCursor.Seq == req.UntilSeq
	return out, nil
}

func TestReplayKeepsDBPrefixWhenRaftNextEventExceedsRemainingBudget(t *testing.T) {
	e10, e20 := event(10, 0, "db"), event(20, 10, "raft")
	dbBytes, _ := EventBytes(e10)
	raftBytes, _ := EventBytes(e20)
	h := &replayHistory{prefix: Prefix{Events: []api.Event{e10}, NextCursor: 10, Visible: 10}}
	r := &replayRaft{head: api.ReadHead{Room: "r", Accepted: 20}, events: []api.Event{e20}}
	got, err := (Replay{History: h, Raft: r}).ReadRange(context.Background(), api.ReadRangeRequest{Room: "r", MaxBytes: uint64(len(dbBytes) + len(raftBytes) - 1)})
	if err != nil || got.Complete || len(got.Events) != 1 || got.NextCursor.Seq != 10 {
		t.Fatalf("result=%+v err=%v", got, err)
	}
}

func TestReplayPreservesCodedDBAndRaftErrors(t *testing.T) {
	busy := &api.StatusError{Code: api.CodeBusy, Message: "next event exceeds budget"}
	h := &replayHistory{err: busy}
	r := &replayRaft{head: api.ReadHead{Room: "r", Accepted: 10, MinAvailable: 10}}
	_, err := (Replay{History: h, Raft: r}).ReadRange(context.Background(), api.ReadRangeRequest{Room: "r", UntilSeq: 10, MaxBytes: 1})
	if !errors.Is(err, busy) || r.rangeCalls != 0 {
		t.Fatalf("err=%v raft calls=%d", err, r.rangeCalls)
	}

	h.err = errors.New("db down")
	r.rangeErr = busy
	_, err = (Replay{History: h, Raft: r}).ReadRange(context.Background(), api.ReadRangeRequest{Room: "r", UntilSeq: 10, MaxBytes: 1})
	if !errors.Is(err, busy) {
		t.Fatal(err)
	}

	h.err = context.Canceled
	r.rangeErr = nil
	before := r.rangeCalls
	_, err = (Replay{History: h, Raft: r}).ReadRange(context.Background(), api.ReadRangeRequest{Room: "r", UntilSeq: 10, MaxBytes: 1})
	if !errors.Is(err, context.Canceled) || r.rangeCalls != before {
		t.Fatalf("err=%v raft calls=%d", err, r.rangeCalls)
	}
}

func TestReplayValidatesEmptyDBPrefixAtVisibleEndpoint(t *testing.T) {
	h := &replayHistory{prefix: Prefix{Visible: 10}}
	r := &replayRaft{head: api.ReadHead{Room: "r", Accepted: 10}, rangeErr: &api.StatusError{Code: api.CodeNeedReplay}}
	_, err := (Replay{History: h, Raft: r}).ReadRange(context.Background(), api.ReadRangeRequest{Room: "r", UntilSeq: 10, MaxBytes: 4096})
	expectCode(t, err, api.CodeNeedReplay)
}

func TestReplayFreezesDBPrefixThenReadsRaftSuffix(t *testing.T) {
	e10, e1001 := event(10, 0, "db"), event(1001, 10, "raft")
	h := &replayHistory{prefix: Prefix{Events: []api.Event{e10}, NextCursor: 10, Visible: 10}}
	r := &replayRaft{head: api.ReadHead{Room: "r", Accepted: 1001, MinAvailable: 10}, events: []api.Event{e1001}}
	got, err := (Replay{History: h, Raft: r}).ReadRange(context.Background(), api.ReadRangeRequest{Room: "r", MaxBytes: 4096})
	if err != nil || !got.Complete || len(got.Events) != 2 || got.Events[1].PrevSeq != 10 {
		t.Fatalf("result=%+v err=%v", got, err)
	}
	if h.calls != 1 || r.headCalls != 1 || r.rangeCalls != 1 {
		t.Fatalf("history=%d head=%d range=%d", h.calls, r.headCalls, r.rangeCalls)
	}
}

func TestReplayReturnsByteLimitedDBPageWithoutChangingV0(t *testing.T) {
	e10, e20 := event(10, 0, "a"), event(20, 10, "b")
	h := &replayHistory{prefix: Prefix{Events: []api.Event{e10}, NextCursor: 10, Visible: 20}}
	r := &replayRaft{head: api.ReadHead{Room: "r", Accepted: 20}, events: []api.Event{e20}}
	got, err := (Replay{History: h, Raft: r}).ReadRange(context.Background(), api.ReadRangeRequest{Room: "r", MaxBytes: uint64(eventBytes(e10))})
	if err != nil || got.Complete || len(got.Events) != 1 || r.rangeCalls != 0 || h.calls != 1 {
		t.Fatalf("result=%+v err=%v history=%d raft=%d", got, err, h.calls, r.rangeCalls)
	}
}

func TestReplayHistoryFailureUsesOnlyCompleteRetainedRange(t *testing.T) {
	h := &replayHistory{err: errors.New("db down")}
	e := event(10, 0, "retained")
	r := &replayRaft{head: api.ReadHead{Room: "r", Accepted: 10, MinAvailable: 10}, events: []api.Event{e}}
	got, err := (Replay{History: h, Raft: r}).ReadRange(context.Background(), api.ReadRangeRequest{Room: "r", UntilSeq: 10, MaxBytes: 4096})
	if err != nil || !got.Complete {
		t.Fatalf("result=%+v err=%v", got, err)
	}

	_, err = (Replay{History: h, Raft: r}).ReadRange(context.Background(), api.ReadRangeRequest{Room: "r", AfterSeq: 5, UntilSeq: 10, MaxBytes: 4096})
	expectCode(t, err, api.CodeExpired)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = (Replay{History: h, Raft: r}).ReadRange(ctx, api.ReadRangeRequest{Room: "r", UntilSeq: 10, MaxBytes: 4096})
	if !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestReplayPausedHistoryFallsBackWithinParentDeadline(t *testing.T) {
	h := &replayHistory{block: true}
	e := event(10, 0, "retained")
	r := &replayRaft{head: api.ReadHead{Room: "r", Accepted: 10}, events: []api.Event{e}}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	got, err := (Replay{History: h, Raft: r}).ReadRange(ctx, api.ReadRangeRequest{Room: "r", UntilSeq: 10, MaxBytes: 4096})
	if err != nil || !got.Complete || r.rangeCalls != 1 {
		t.Fatalf("result=%+v err=%v raft=%d", got, err, r.rangeCalls)
	}
}

func TestReplayParentCancellationDoesNotFallback(t *testing.T) {
	h := &replayHistory{block: true}
	r := &replayRaft{head: api.ReadHead{Room: "r", Accepted: 10}}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := (Replay{History: h, Raft: r}).ReadRange(ctx, api.ReadRangeRequest{Room: "r", UntilSeq: 10, MaxBytes: 4096})
	if !errors.Is(err, context.Canceled) || r.rangeCalls != 0 {
		t.Fatalf("err=%v raft calls=%d", err, r.rangeCalls)
	}
}

func TestReplayByteLimitedPrefixPreservesPending(t *testing.T) {
	e := event(10, 0, "partial")
	h := &replayHistory{prefix: Prefix{Events: []api.Event{e}, NextCursor: 10, Visible: 20}}
	r := &replayRaft{head: api.ReadHead{Room: "r", Accepted: 20}}
	got, err := (Replay{History: h, Raft: r}).ReadRange(context.Background(), api.ReadRangeRequest{Room: "r", UntilSeq: 30, MaxBytes: uint64(eventBytes(e))})
	if err != nil || got.Complete || !got.Pending || got.NextCursor.Seq != 10 {
		t.Fatalf("got=%+v err=%v", got, err)
	}
}
