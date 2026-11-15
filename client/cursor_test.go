package client

import (
	"github.com/YansIlinta/X-Plore/api"
	"testing"
)

func testEvent(seq, prev uint64) api.Event {
	return api.Event{Room: "r", Seq: seq, PrevSeq: prev, GroupID: "g", AcceptedIndex: seq, OwnerEpoch: 1, AcceptViewEpoch: 1, Key: api.BusinessKey{Room: "r", UID: "u", Scope: "s", ClientMsgID: "m"}, OriginalHash: "YQ==", PayloadHash: "Yg==", Body: []byte("body")}
}
func TestCursorUsesPrevAllowsHolesAndRejectsDuplicateConflict(t *testing.T) {
	cursor := NewCursor(api.Cursor{Room: "r"})
	for _, e := range []api.Event{testEvent(10, 0), testEvent(1001, 10)} {
		if shown, err := cursor.Apply(e); err != nil || !shown {
			t.Fatalf("shown=%v err=%v", shown, err)
		}
	}
	if cursor.Cursor().Seq != 1001 {
		t.Fatal(cursor.Cursor())
	}
	if shown, err := cursor.Apply(testEvent(1001, 10)); err != nil || shown {
		t.Fatalf("duplicate: shown=%v err=%v", shown, err)
	}
	conflict := testEvent(1001, 10)
	conflict.Body = []byte("different")
	if _, err := cursor.Apply(conflict); err == nil {
		t.Fatal("same seq changed body with unchanged hash accepted")
	}
	if _, err := cursor.Apply(testEvent(1003, 1002)); err == nil || cursor.Cursor().Seq != 1001 {
		t.Fatal("gap advanced displayed cursor")
	}
}
func TestCursorRejectsIncompleteEvent(t *testing.T) {
	cursor := NewCursor(api.Cursor{Room: "r"})
	e := testEvent(1, 0)
	e.PayloadHash = ""
	if _, err := cursor.Apply(e); err == nil || cursor.Cursor().Seq != 0 {
		t.Fatal("incomplete canonical event advanced cursor")
	}
}
