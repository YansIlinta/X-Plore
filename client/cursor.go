// Package client 保存客户端完整展示边界；调用者应在展示后持久化 Cursor。
package client

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"

	"github.com/YansIlinta/X-Plore/api"
)

// Tracker 按 prev 链推进，不能用最大收到序号代替完整游标。
// 近期重复的完整事件摘要有界保存；游标之前且不在窗口的帧明确要求重新同步。
type Tracker struct {
	cursor api.Cursor
	seen   map[uint64][32]byte
	order  []uint64
}

func NewCursor(cursor api.Cursor) *Tracker {
	return &Tracker{cursor: cursor, seen: make(map[uint64][32]byte)}
}
func (t *Tracker) Cursor() api.Cursor { return t.cursor }
func (t *Tracker) Apply(e api.Event) (bool, error) {
	if e.Room != t.cursor.Room || e.Key.Room != e.Room || e.Seq == 0 || e.Seq <= e.PrevSeq || e.GroupID == "" || e.Key.UID == "" || e.Key.Scope == "" || e.Key.ClientMsgID == "" || e.OriginalHash == "" || e.PayloadHash == "" || e.AcceptedIndex == 0 || e.OwnerEpoch == 0 {
		return false, &api.StatusError{Code: api.CodeConflict, Message: "incomplete or invalid canonical event"}
	}
	encoded, err := json.Marshal(e)
	if err != nil {
		return false, err
	}
	digest := sha256.Sum256(encoded)
	if old, ok := t.seen[e.Seq]; ok {
		if old != digest {
			return false, &api.StatusError{Code: api.CodeConflict, Message: fmt.Sprintf("different event at seq %d", e.Seq)}
		}
		return false, nil
	}
	if e.Seq <= t.cursor.Seq {
		return false, &api.StatusError{Code: api.CodeNeedReplay, Message: "duplicate predates retained client digest window"}
	}
	if e.PrevSeq != t.cursor.Seq {
		return false, &api.StatusError{Code: api.CodeNeedReplay, Message: fmt.Sprintf("prev %d does not match displayed %d", e.PrevSeq, t.cursor.Seq)}
	}
	t.seen[e.Seq] = digest
	t.order = append(t.order, e.Seq)
	if len(t.order) > 4096 {
		delete(t.seen, t.order[0])
		t.order = t.order[1:]
	}
	t.cursor.Seq = e.Seq
	return true, nil
}
