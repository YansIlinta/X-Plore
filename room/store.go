package room

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/YansIlinta/X-Plore/api"
	"github.com/YansIlinta/X-Plore/archive"
	"github.com/YansIlinta/X-Plore/internal/raft"
	bolt "go.etcd.io/bbolt"
)

var (
	metaBucket       = []byte("meta")
	roomsBucket      = []byte("rooms")
	scopesBucket     = []byte("scopes")
	controlsBucket   = []byte("controls")
	resultsBucket    = []byte("results")
	dedupeBucket     = []byte("dedupe")
	eventsBucket     = []byte("events")
	outboxBucket     = []byte("outbox")
	roomEventsBucket = []byte("room_events")
	viewsBucket      = []byte("views")
	configKey        = []byte("config")
	capacityKey      = []byte("capacity")
	appliedKey       = []byte("applied")
	clockKey         = []byte("clock")
	publishedKey     = []byte("published")
)

type FSM struct {
	db        *bolt.DB
	notifyMu  sync.Mutex
	committed chan struct{}
}
type scopeRecord struct{ ExpiresTick uint64 }
type controlRecord struct {
	Command Command
	Result  ApplyResult
}
type dedupeRecord struct {
	OriginalHash  string
	MediaOffsetMS int64
	Result        *api.AcceptResult
}

func Open(path string, config Config) (*FSM, error) {
	if config.GroupID == "" || len(config.GroupID) > MaxArchiveIdentifierBytes {
		return nil, fmt.Errorf("room: group ID must be 1..255 bytes")
	}
	db, err := bolt.Open(path, 0600, &bolt.Options{Timeout: time.Second})
	if err != nil {
		return nil, err
	}
	err = db.Update(func(tx *bolt.Tx) error {
		for _, name := range [][]byte{metaBucket, roomsBucket, scopesBucket, controlsBucket, resultsBucket, dedupeBucket, eventsBucket, outboxBucket, roomEventsBucket, viewsBucket} {
			if _, err := tx.CreateBucketIfNotExists(name); err != nil {
				return err
			}
		}
		var stored Config
		err := read(tx, metaBucket, configKey, &stored)
		if errors.Is(err, ErrNotFound) {
			return put(tx, metaBucket, configKey, config)
		}
		if err != nil {
			return err
		}
		if stored != config {
			return fmt.Errorf("room: group config mismatch")
		}
		return nil
	})
	if err == nil {
		var dir *os.File
		dir, err = os.Open(filepath.Dir(path))
		if err == nil {
			err = errors.Join(dir.Sync(), dir.Close())
		}
	}
	if err != nil {
		return nil, errors.Join(err, db.Close())
	}
	return &FSM{db: db, committed: make(chan struct{})}, nil
}
func (f *FSM) Close() error { return f.db.Close() }
func indexKey(index uint64) []byte {
	b := make([]byte, 8)
	binary.BigEndian.PutUint64(b, index)
	return b
}
func tuple(parts ...string) []byte { data, _ := json.Marshal(parts); return data }
func messageKey(key api.BusinessKey) []byte {
	return tuple(key.Room, key.UID, key.Scope, key.ClientMsgID)
}
func read(tx *bolt.Tx, bucket, key []byte, dest any) error {
	data := tx.Bucket(bucket).Get(key)
	if data == nil {
		return ErrNotFound
	}
	return json.Unmarshal(data, dest)
}
func put(tx *bolt.Tx, bucket, key []byte, value any) error {
	data, err := json.Marshal(value)
	if err != nil {
		return err
	}
	return tx.Bucket(bucket).Put(key, data)
}
func clockState(tx *bolt.Tx) (ClockState, error) {
	var state ClockState
	err := read(tx, metaBucket, clockKey, &state)
	if errors.Is(err, ErrNotFound) {
		err = nil
	}
	return state, err
}
func roomState(tx *bolt.Tx, room string) (RoomState, error) {
	var state RoomState
	err := read(tx, roomsBucket, []byte(room), &state)
	if errors.Is(err, ErrNotFound) {
		err = nil
	}
	return state, err
}

// Apply 只接收 Raft 已提交前缀；重复恢复跳过，缺口表示接线错误，必须停节点。
func (f *FSM) Apply(entry raft.Entry) error {
	err := f.db.Update(func(tx *bolt.Tx) error {
		var applied uint64
		if b := tx.Bucket(metaBucket).Get(appliedKey); b != nil {
			applied = binary.BigEndian.Uint64(b)
		}
		if entry.Index <= applied {
			return nil
		}
		if entry.Index != applied+1 {
			return fmt.Errorf("room: apply gap: have %d got %d", applied, entry.Index)
		}
		if entry.Type == raft.EntryCommand {
			var command Command
			if err := json.Unmarshal(entry.Command, &command); err != nil {
				return err
			}
			result, err := applyCommand(tx, entry.Index, command)
			if err != nil {
				return err
			}
			if err = put(tx, resultsBucket, indexKey(entry.Index), result); err != nil {
				return err
			}
		} else if entry.Type != raft.EntryBarrier {
			return fmt.Errorf("room: unknown entry type %d", entry.Type)
		}
		return tx.Bucket(metaBucket).Put(appliedKey, indexKey(entry.Index))
	})
	if err == nil {
		f.notifyCommitted()
	}
	return err
}

func (f *FSM) notifyCommitted() {
	// 先持久提交再唤醒；通知只触发索引重读，不承载正文或阻塞Apply。
	f.notifyMu.Lock()
	close(f.committed)
	f.committed = make(chan struct{})
	f.notifyMu.Unlock()
}
func (f *FSM) Result(index uint64) (ApplyResult, error) {
	var result ApplyResult
	err := f.db.View(func(tx *bolt.Tx) error { return read(tx, resultsBucket, indexKey(index), &result) })
	return result, err
}
func (f *FSM) Applied() (uint64, error) {
	var index uint64
	err := f.db.View(func(tx *bolt.Tx) error {
		if b := tx.Bucket(metaBucket).Get(appliedKey); b != nil {
			index = binary.BigEndian.Uint64(b)
		}
		return nil
	})
	return index, err
}
func (f *FSM) ReadRoom(room string) (RoomState, error) {
	var state RoomState
	err := f.db.View(func(tx *bolt.Tx) error { var err error; state, err = roomState(tx, room); return err })
	return state, err
}
func (f *FSM) Clock() (ClockState, error) {
	var state ClockState
	err := f.db.View(func(tx *bolt.Tx) error { var err error; state, err = clockState(tx); return err })
	return state, err
}
func (f *FSM) GetStatus(key api.BusinessKey) (*api.AcceptResult, error) {
	var result dedupeRecord
	err := f.db.View(func(tx *bolt.Tx) error { return read(tx, dedupeBucket, messageKey(key), &result) })
	return result.Result, err
}

// Admission 在创建提议前检查持久预算；并发提议仍可能消耗额度，
// 因此Apply保留确定性的最终检查。
func (f *FSM) Admission(req api.AppendRequest) (*api.AcceptResult, error) {
	if req.Key.Room == "" || req.Key.UID == "" || req.Key.Scope == "" || req.Key.ClientMsgID == "" {
		return nil, &Error{Code: api.CodeUnavailable, Message: "complete message key required"}
	}
	if !archiveIdentifiersValid(req.Key) {
		return nil, &Error{Code: api.CodeUnavailable, Message: "archive identifier exceeds 255 bytes"}
	}
	var existing *api.AcceptResult
	err := f.db.View(func(tx *bolt.Tx) error {
		clock, err := clockState(tx)
		if err != nil {
			return err
		}
		var scope scopeRecord
		err = read(tx, scopesBucket, tuple(req.Key.UID, req.Key.Scope), &scope)
		if errors.Is(err, ErrNotFound) || err == nil && clock.Tick >= scope.ExpiresTick {
			return &Error{Code: api.CodeScopeExpired, Message: "scope missing or expired"}
		}
		if err != nil {
			return err
		}
		var duplicate dedupeRecord
		err = read(tx, dedupeBucket, messageKey(req.Key), &duplicate)
		if err == nil {
			if PayloadHash(req.OriginalBody, req.OffsetMS) != duplicate.OriginalHash || req.OffsetMS != duplicate.MediaOffsetMS {
				return &Error{Code: api.CodeConflict, Message: "message ID reused with different original payload", KnownEpoch: duplicate.Result.Event.OwnerEpoch}
			}
			existing = duplicate.Result
			return nil
		}
		if !errors.Is(err, ErrNotFound) {
			return err
		}
		var capacity capacityState
		err = read(tx, metaBucket, capacityKey, &capacity)
		if err != nil && !errors.Is(err, ErrNotFound) {
			return err
		}
		if len(req.Body) > MaxBodyBytes || len(req.OriginalBody) > MaxBodyBytes || capacity.Events >= MaxEvents || capacity.PayloadBytes+uint64(len(req.Body)) > MaxPayloadBytes {
			return &Error{Code: api.CodeBusy, Message: "R01 event capacity exhausted"}
		}
		return nil
	})
	return existing, err
}

func (f *FSM) Published() (archive.PublishCheckpoint, error) {
	var checkpoint archive.PublishCheckpoint
	err := f.db.View(func(tx *bolt.Tx) error {
		err := read(tx, metaBucket, publishedKey, &checkpoint)
		if errors.Is(err, ErrNotFound) {
			return nil
		}
		return err
	})
	return checkpoint, err
}

// ListCommitted 扫描的是索引，不把历史正文常驻内存；limit 是硬边界。
func (f *FSM) ListCommitted(afterIndex uint64, limit int) ([]*api.Event, error) {
	if limit < 1 || limit > 500 {
		return nil, fmt.Errorf("room: outbox limit must be 1..500")
	}
	events := make([]*api.Event, 0, limit)
	err := f.db.View(func(tx *bolt.Tx) error {
		cursor := tx.Bucket(outboxBucket).Cursor()
		key, _ := cursor.Seek(indexKey(afterIndex))
		if key != nil && binary.BigEndian.Uint64(key) == afterIndex {
			key, _ = cursor.Next()
		}
		for ; key != nil && len(events) < limit; key, _ = cursor.Next() {
			var event api.Event
			if err := read(tx, eventsBucket, key, &event); err != nil {
				return err
			}
			events = append(events, &event)
		}
		return nil
	})
	return events, err
}
