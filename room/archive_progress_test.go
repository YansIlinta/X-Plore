package room

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"github.com/YansIlinta/X-Plore/api"
	"github.com/YansIlinta/X-Plore/archive"
	bolt "go.etcd.io/bbolt"
)

type countingNode struct{ proposals int }

func (n *countingNode) Propose(context.Context, []byte, string) (uint64, error) {
	n.proposals++
	return 0, errors.New("unexpected proposal")
}
func (*countingNode) Barrier(context.Context) (uint64, error) { return 0, nil }

func TestAcceptAdmissionSkipsProposalForBudgetAndCanonicalRetry(t *testing.T) {
	d := newDirect(t)
	setupDirect(d)
	canonical := d.success(draft("canonical")).Accepted
	node := &countingNode{}
	a := NewAuthority(node, d.f)

	retry := *draft("canonical").Accept
	retry.Body = []byte("new filtered body")
	got, err := a.Accept(context.Background(), "new owner", retry)
	if err != nil || got.Event.AcceptedIndex != canonical.Event.AcceptedIndex || node.proposals != 0 {
		t.Fatalf("retry=%+v err=%v proposals=%d", got, err, node.proposals)
	}

	if err = d.f.db.Update(func(tx *bolt.Tx) error {
		return put(tx, metaBucket, capacityKey, capacityState{Events: MaxEvents})
	}); err != nil {
		t.Fatal(err)
	}
	_, err = a.Accept(context.Background(), "owner", *draft("new").Accept)
	var status *Error
	if !errors.As(err, &status) || status.Code != api.CodeBusy || node.proposals != 0 {
		t.Fatalf("err=%v proposals=%d", err, node.proposals)
	}
}

func TestArchiveIdentifierBoundBeforeAndDuringApply(t *testing.T) {
	d := newDirect(t)
	setupDirect(d)
	cmd := draft(strings.Repeat("x", MaxArchiveIdentifierBytes+1))
	node := &countingNode{}
	_, err := NewAuthority(node, d.f).Accept(context.Background(), "owner", *cmd.Accept)
	var status *Error
	if !errors.As(err, &status) || status.Code != api.CodeUnavailable || node.proposals != 0 {
		t.Fatalf("admission err=%v proposals=%d", err, node.proposals)
	}
	requireCode(t, d.apply(cmd), api.CodeUnavailable)

	if _, err = Open(filepath.Join(t.TempDir(), "oversized.db"), Config{GroupID: strings.Repeat("g", MaxArchiveIdentifierBytes+1)}); err == nil {
		t.Fatal("oversized group ID accepted")
	}
}

func TestAdmissionDoesNotBypassExpiredScopeForDuplicate(t *testing.T) {
	d := newDirect(t)
	setupDirect(d)
	d.success(draft("canonical"))
	if err := d.f.db.Update(func(tx *bolt.Tx) error {
		return put(tx, metaBucket, clockKey, ClockState{Tick: 100})
	}); err != nil {
		t.Fatal(err)
	}
	node := &countingNode{}
	_, err := NewAuthority(node, d.f).Accept(context.Background(), "owner", *draft("canonical").Accept)
	var status *Error
	if !errors.As(err, &status) || status.Code != api.CodeScopeExpired || node.proposals != 0 {
		t.Fatalf("err=%v proposals=%d", err, node.proposals)
	}
}

func TestPublishedCheckpointCASBoundaryAndSnapshot(t *testing.T) {
	d := newDirect(t)
	setupDirect(d)
	event := d.success(draft("one")).Accepted.Event
	zero := archive.PublishCheckpoint{}
	initialized := archive.PublishCheckpoint{Engine: "kafka", Stream: "events", Partitions: 4}
	if result := d.apply(Command{Kind: "advance_published", PublishedFrom: &zero, PublishedNext: &initialized}); result.Error != nil {
		t.Fatal(result.Error)
	}
	first := initialized
	first.Through = event.AcceptedIndex
	if result := d.apply(Command{Kind: "advance_published", PublishedFrom: &initialized, PublishedNext: &first}); result.Error != nil {
		t.Fatal(result.Error)
	}
	stale := archive.PublishCheckpoint{Engine: "kafka", Stream: "events", Partitions: 4, Through: event.AcceptedIndex + 1}
	requireCode(t, d.apply(Command{Kind: "advance_published", PublishedFrom: &zero, PublishedNext: &stale}), api.CodeConflict)
	badBoundary := first
	badBoundary.Through++
	requireCode(t, d.apply(Command{Kind: "advance_published", PublishedFrom: &first, PublishedNext: &badBoundary}), api.CodeConflict)

	index, snapshot, err := d.f.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	restored := newDirect(t)
	if err = restored.f.Restore(index, snapshot); err != nil {
		t.Fatal(err)
	}
	got, err := restored.f.Published()
	if err != nil || got != first {
		t.Fatalf("checkpoint=%+v err=%v", got, err)
	}
}
