package room

import "testing"

func TestCommittedFeedWakeObservesPersistedCanonicalEvent(t *testing.T) {
	d := newDirect(t)
	setupDirect(d)
	wake := d.f.CommittedChanges()
	accepted := d.success(draft("feed-event")).Accepted.Event
	select {
	case <-wake:
	default:
		t.Fatal("committed event did not wake feed")
	}
	events, err := d.f.ListCommitted(accepted.AcceptedIndex-1, 1)
	if err != nil || len(events) != 1 || events[0].Seq != accepted.Seq || events[0].AcceptedIndex != accepted.AcceptedIndex {
		t.Fatalf("feed event not persisted at wake: %+v err=%v", events, err)
	}
	wake = d.f.CommittedChanges()
	select {
	case <-wake:
		t.Fatal("fresh notification was already closed")
	default:
	}
}
