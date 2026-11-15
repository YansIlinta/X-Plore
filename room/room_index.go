package room

import (
	"bytes"
	"encoding/json"
	"github.com/YansIlinta/X-Plore/api"
	bolt "go.etcd.io/bbolt"
)

func roomEventPrefix(room string) []byte { return append(tuple(room), 0) }
func roomEventKey(room string, seq uint64) []byte {
	return append(roomEventPrefix(room), indexKey(seq)...)
}
func readHead(tx *bolt.Tx, room string) (api.ReadHead, error) {
	state, err := roomState(tx, room)
	if err != nil {
		return api.ReadHead{}, err
	}
	head := api.ReadHead{Room: room, Accepted: state.LastAcceptedSeq}
	if state.CurrentView != nil {
		head.ViewEpoch = state.CurrentView.ViewEpoch
	}
	prefix := roomEventPrefix(room)
	k, index := tx.Bucket(roomEventsBucket).Cursor().Seek(prefix)
	if bytes.HasPrefix(k, prefix) {
		var event api.Event
		if err := read(tx, eventsBucket, index, &event); err != nil {
			return api.ReadHead{}, err
		}
		head.MinAvailable = event.Seq
	}
	return head, nil
}
func (f *FSM) ReadHead(room string) (api.ReadHead, error) {
	var head api.ReadHead
	err := f.db.View(func(tx *bolt.Tx) error { var err error; head, err = readHead(tx, room); return err })
	return head, err
}

// 房间磁盘索引按真实 seq 扫描；不能把跳号当成缺失正文。
func (f *FSM) ReadRange(req api.ReadRangeRequest) (api.ReadRangeResult, error) {
	if req.MaxBytes == 0 || req.MaxBytes > MaxViewBytes {
		return api.ReadRangeResult{}, &Error{Code: api.CodeUnavailable, Message: "read budget must be 1..1048576 bytes"}
	}
	result := api.ReadRangeResult{NextCursor: api.Cursor{Room: req.Room, Seq: req.AfterSeq}, UntilSeq: req.UntilSeq}
	err := f.db.View(func(tx *bolt.Tx) error {
		head, err := readHead(tx, req.Room)
		if err != nil {
			return err
		}
		if result.UntilSeq == 0 {
			result.UntilSeq = head.Accepted
		}
		if req.AfterSeq > result.UntilSeq {
			return &Error{Code: api.CodeUnavailable, Message: "cursor exceeds range"}
		}
		if req.AfterSeq != 0 && tx.Bucket(roomEventsBucket).Get(roomEventKey(req.Room, req.AfterSeq)) == nil {
			return &Error{Code: api.CodeNeedReplay, Message: "cursor is not a retained chain boundary"}
		}
		if result.UntilSeq != 0 && result.UntilSeq <= head.Accepted && tx.Bucket(roomEventsBucket).Get(roomEventKey(req.Room, result.UntilSeq)) == nil {
			return &Error{Code: api.CodeNeedReplay, Message: "range end is not a retained chain boundary"}
		}
		prefix := roomEventPrefix(req.Room)
		cursor := tx.Bucket(roomEventsBucket).Cursor()
		seek := roomEventKey(req.Room, req.AfterSeq)
		key, index := cursor.Seek(seek)
		if bytes.Equal(key, seek) {
			key, index = cursor.Next()
		}
		var used uint64
		for ; bytes.HasPrefix(key, prefix); key, index = cursor.Next() {
			var event api.Event
			if err := read(tx, eventsBucket, index, &event); err != nil {
				return err
			}
			if event.Seq > result.UntilSeq {
				break
			}
			if event.PrevSeq != result.NextCursor.Seq {
				return &Error{Code: api.CodeNeedReplay, Message: "cursor is not a retained chain boundary"}
			}
			// 预算计算包含序列化后的完整事件而不只计算正文。
			encoded, err := json.Marshal(event)
			if err != nil {
				return err
			}
			if used+uint64(len(encoded)) > req.MaxBytes {
				if len(result.Events) == 0 {
					return &Error{Code: api.CodeBusy, Message: "read budget smaller than next event"}
				}
				break
			}
			used += uint64(len(encoded))
			result.Events = append(result.Events, event)
			result.NextCursor.Seq = event.Seq
		}
		result.Complete = result.NextCursor.Seq == result.UntilSeq
		result.Pending = !result.Complete && head.Accepted < result.UntilSeq
		return nil
	})
	return result, err
}
