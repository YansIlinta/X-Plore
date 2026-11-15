package room

import (
	"encoding/json"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/YansIlinta/X-Plore/api"
)

func TestFSMSnapshotRestoresViewsDedupeAndRoomIndex(t *testing.T) {
	d := newDirect(t)
	setupDirect(d)
	v1 := d.success(installCommand("v1", 0)).View
	first := d.success(draft("one")).Accepted
	v2 := d.success(installCommand("v2", 1)).View
	second := d.success(draft("two")).Accepted
	index, data, err := d.f.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	restored, err := Open(filepath.Join(t.TempDir(), "restored.db"), Config{GroupID: "group"})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := restored.Close(); err != nil {
			t.Error(err)
		}
	}()
	if err = restored.Restore(index, data); err != nil {
		t.Fatal(err)
	}
	room, err := restored.ReadRoom("room")
	if err != nil || !reflect.DeepEqual(room.CurrentView, v2) || !reflect.DeepEqual(room.PreviousView, v1) || room.NextSeq != 3 {
		t.Fatalf("room=%+v err=%v", room, err)
	}
	copied := &directFSM{f: restored, t: t, index: index}
	if got := copied.success(draft("one")).Accepted; !reflect.DeepEqual(first, got) {
		t.Fatalf("retry=%+v", got)
	}
	copied.success(retireCommand("v1"))
	got, err := restored.ReadRange(api.ReadRangeRequest{Room: "room", AfterSeq: 1, UntilSeq: 2, MaxBytes: 4096})
	if err != nil || !got.Complete || len(got.Events) != 1 || !reflect.DeepEqual(got.Events[0], *second.Event) {
		t.Fatalf("range=%+v err=%v", got, err)
	}
	nextIndex, next, err := restored.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	if err = d.f.Restore(nextIndex, next); err != nil {
		t.Fatal(err)
	}
	retired, err := d.f.ViewStatus("room", "v1")
	if err != nil || !retired.Retired || !reflect.DeepEqual(retired.View, *v1) {
		t.Fatalf("retired=%+v err=%v", retired, err)
	}
	if status, err := d.f.GetStatus(draft("one").Accept.Key); err != nil || !reflect.DeepEqual(status, first) {
		t.Fatalf("status=%+v err=%v", status, err)
	}
	// 拒绝坏快照时 applied、正文和 view 均不改变。
	_, before, err := d.f.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	var invalid stateSnapshot
	if err = json.Unmarshal(next, &invalid); err != nil {
		t.Fatal(err)
	}
	invalid.Buckets = append(invalid.Buckets, invalid.Buckets[0])
	bad, err := json.Marshal(invalid)
	if err != nil {
		t.Fatal(err)
	}
	if err = d.f.Restore(nextIndex, bad); err == nil {
		t.Fatal("duplicate snapshot bucket accepted")
	}
	if err = d.f.Restore(nextIndex+1, next); err == nil {
		t.Fatal("wrong snapshot index accepted")
	}
	_, after, err := d.f.Snapshot()
	if err != nil || !reflect.DeepEqual(before, after) {
		t.Fatalf("failed restore mutated state: %v", err)
	}
	other, err := Open(filepath.Join(t.TempDir(), "other.db"), Config{GroupID: "other-group"})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := other.Close(); err != nil {
			t.Error(err)
		}
	}()
	if err = other.Restore(nextIndex, next); err == nil {
		t.Fatal("foreign group snapshot accepted")
	}
}
func TestFSMReopenPersistedResultAndGroup(t *testing.T) {
	path := filepath.Join(t.TempDir(), "fsm.db")
	f, err := Open(path, Config{GroupID: "group"})
	if err != nil {
		t.Fatal(err)
	}
	d := &directFSM{f: f, t: t}
	setupDirect(d)
	first := d.success(draft("one")).Accepted
	if err = f.Close(); err != nil {
		t.Fatal(err)
	}
	if wrong, err := Open(path, Config{GroupID: "wrong"}); err == nil {
		_ = wrong.Close()
		t.Fatal("wrong group opened")
	}
	f, err = Open(path, Config{GroupID: "group"})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := f.Close(); err != nil {
			t.Error(err)
		}
	}()
	d.f = f
	if got := d.success(draft("one")).Accepted; !reflect.DeepEqual(got, first) {
		t.Fatalf("reopened retry=%+v", got)
	}
	got, err := f.Result(first.Event.AcceptedIndex)
	if err != nil || !reflect.DeepEqual(got.Accepted, first) {
		t.Fatalf("durable result=%+v err=%v", got, err)
	}
}
