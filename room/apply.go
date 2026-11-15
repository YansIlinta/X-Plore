package room

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"

	"github.com/YansIlinta/X-Plore/api"
	"github.com/YansIlinta/X-Plore/archive"
	bolt "go.etcd.io/bbolt"
)

func applyCommand(tx *bolt.Tx, index uint64, cmd Command) (ApplyResult, error) {
	clock, err := clockState(tx)
	if err != nil {
		return ApplyResult{}, err
	}
	switch cmd.Kind {
	case "advance_published":
		return applyAdvancePublished(tx, cmd)
	case "install_view":
		return applyInstallView(tx, index, cmd)
	case "retire_view":
		return applyRetireView(tx, cmd)
	case "tick":
		// 重复或迟到的提议不能额外消耗租约，也不能推进服务端时间。
		if cmd.ExpectedTick != clock.Tick {
			return ApplyResult{}, nil
		}
		if clock.Tick == math.MaxUint64 || cmd.ServerTimeMS < clock.ServerTimeMS {
			return fail(api.CodeUnavailable, "tick/time cannot advance", 0), nil
		}
		clock.Tick++
		clock.ServerTimeMS = cmd.ServerTimeMS
		return ApplyResult{}, put(tx, metaBucket, clockKey, clock)
	case "accept":
		return applyAccept(tx, index, clock, cmd.Owner, cmd.ServerTimeMS, cmd.Accept)
	case "acquire", "renew", "alloc", "scope":
		if cmd.RequestID == "" {
			return fail(api.CodeUnavailable, "request ID required", 0), nil
		}
	default:
		return ApplyResult{}, fmt.Errorf("room: unknown command %q", cmd.Kind)
	}
	var key []byte
	if cmd.Kind == "scope" {
		key = tuple("scope", cmd.UID, cmd.ScopeID, cmd.RequestID)
	} else {
		key = tuple("room", cmd.Room, cmd.RequestID)
	}
	var previous controlRecord
	err = read(tx, controlsBucket, key, &previous)
	if err == nil {
		old, _ := json.Marshal(previous.Command)
		current, _ := json.Marshal(cmd)
		if !bytes.Equal(old, current) {
			return fail(api.CodeConflict, "request ID reused with different command", 0), nil
		}
		return previous.Result, nil
	}
	if !errors.Is(err, ErrNotFound) {
		return ApplyResult{}, err
	}
	var result ApplyResult
	if cmd.Kind == "scope" {
		result, err = applyScope(tx, clock, cmd)
	} else {
		result, err = applyRoom(tx, clock, cmd)
	}
	if err != nil {
		return ApplyResult{}, err
	}
	return result, put(tx, controlsBucket, key, controlRecord{cmd, result})
}

func applyAdvancePublished(tx *bolt.Tx, cmd Command) (ApplyResult, error) {
	if cmd.PublishedFrom == nil || cmd.PublishedNext == nil {
		return fail(api.CodeUnavailable, "published checkpoints required", 0), nil
	}
	var current archive.PublishCheckpoint
	err := read(tx, metaBucket, publishedKey, &current)
	if err != nil && !errors.Is(err, ErrNotFound) {
		return ApplyResult{}, err
	}
	if current != *cmd.PublishedFrom {
		return fail(api.CodeConflict, "published checkpoint changed", 0), nil
	}
	next := *cmd.PublishedNext
	if next.Engine == "" || next.Stream == "" || next.Partitions < 1 {
		return fail(api.CodeUnavailable, "invalid published checkpoint", 0), nil
	}
	if current.Engine == "" {
		if next.Through != 0 {
			return fail(api.CodeConflict, "published mapping must be initialized before produce", 0), nil
		}
		return ApplyResult{}, put(tx, metaBucket, publishedKey, next)
	}
	if next.Engine != current.Engine || next.Stream != current.Stream || next.Partitions != current.Partitions {
		return fail(api.CodeConflict, "published mapping is immutable", 0), nil
	}
	if next.Through <= current.Through {
		return fail(api.CodeUnavailable, "published checkpoint must advance", 0), nil
	}
	if tx.Bucket(outboxBucket).Get(indexKey(next.Through)) == nil {
		return fail(api.CodeConflict, "published boundary is not a committed outbox event", 0), nil
	}
	return ApplyResult{}, put(tx, metaBucket, publishedKey, next)
}
func applyScope(tx *bolt.Tx, clock ClockState, cmd Command) (ApplyResult, error) {
	if cmd.UID == "" || cmd.ScopeID == "" || cmd.ExpiresTick <= clock.Tick {
		return fail(api.CodeScopeExpired, "scope missing or expired", 0), nil
	}
	key := tuple(cmd.UID, cmd.ScopeID)
	var old scopeRecord
	err := read(tx, scopesBucket, key, &old)
	if err == nil {
		if old.ExpiresTick != cmd.ExpiresTick {
			return fail(api.CodeConflict, "scope deadline is immutable", 0), nil
		}
		return ApplyResult{}, nil
	}
	if !errors.Is(err, ErrNotFound) {
		return ApplyResult{}, err
	}
	return ApplyResult{}, put(tx, scopesBucket, key, scopeRecord{cmd.ExpiresTick})
}
func checkOwner(room RoomState, clock ClockState, owner string, epoch uint64) *Error {
	if epoch != room.Epoch {
		return &Error{api.CodeNotOwner, "epoch differs", room.Epoch}
	}
	if owner != room.Owner || room.Owner == "" {
		return &Error{api.CodeNotOwner, "owner differs", room.Epoch}
	}
	if clock.Tick >= room.DeadlineTick {
		return &Error{api.CodeNotOwner, "lease expired", room.Epoch}
	}
	return nil
}
func applyRoom(tx *bolt.Tx, clock ClockState, cmd Command) (ApplyResult, error) {
	if cmd.Room == "" || cmd.Owner == "" {
		return fail(api.CodeUnavailable, "room and owner required", 0), nil
	}
	room, err := roomState(tx, cmd.Room)
	if err != nil {
		return ApplyResult{}, err
	}
	if cmd.Kind != "acquire" {
		if err := checkOwner(room, clock, cmd.Owner, cmd.Epoch); err != nil {
			return ApplyResult{Error: err}, nil
		}
	}
	result := ApplyResult{}
	switch cmd.Kind {
	case "acquire":
		if room.Owner != "" && clock.Tick < room.DeadlineTick {
			return fail(api.CodeNotOwner, "room lease is active", room.Epoch), nil
		}
		if room.Epoch == MaxSequence || room.ReservedHi > MaxSequence-BlockSize || clock.Tick > math.MaxUint64-LeaseTicks || room.LeaseGeneration == math.MaxUint64 {
			return fail(api.CodeBusy, "room counter exhausted", room.Epoch), nil
		}
		room.Owner = cmd.Owner
		room.Epoch++
		room.LeaseGeneration++
		room.DeadlineTick = clock.Tick + LeaseTicks
		room.NextSeq = room.ReservedHi + 1
		room.ReservedHi += BlockSize
		result.Lease = lease(room)
	case "renew":
		if clock.Tick > math.MaxUint64-LeaseTicks || room.LeaseGeneration == math.MaxUint64 {
			return fail(api.CodeBusy, "lease counter exhausted", room.Epoch), nil
		}
		room.DeadlineTick = clock.Tick + LeaseTicks
		room.LeaseGeneration++
		result.Lease = lease(room)
	case "alloc":
		if room.NextSeq > room.ReservedHi {
			if room.ReservedHi > MaxSequence-BlockSize {
				return fail(api.CodeBusy, "sequence exhausted", room.Epoch), nil
			}
			room.NextSeq = room.ReservedHi + 1
			room.ReservedHi += BlockSize
		}
		result.Block = block(room)
	}
	return result, put(tx, roomsBucket, []byte(cmd.Room), room)
}

type capacityState struct{ Events, PayloadBytes uint64 }

func applyAccept(tx *bolt.Tx, index uint64, clock ClockState, owner string, serverTimeMS int64, cmd *api.AppendRequest) (ApplyResult, error) {
	if cmd == nil || cmd.Key.Room == "" || cmd.Key.UID == "" || cmd.Key.Scope == "" || cmd.Key.ClientMsgID == "" {
		return fail(api.CodeUnavailable, "complete message key required", 0), nil
	}
	if !archiveIdentifiersValid(cmd.Key) {
		return fail(api.CodeUnavailable, "archive identifier exceeds 255 bytes", 0), nil
	}
	var scope scopeRecord
	err := read(tx, scopesBucket, tuple(cmd.Key.UID, cmd.Key.Scope), &scope)
	if errors.Is(err, ErrNotFound) || err == nil && clock.Tick >= scope.ExpiresTick {
		return fail(api.CodeScopeExpired, "scope missing or expired", 0), nil
	}
	if err != nil {
		return ApplyResult{}, err
	}
	originalHash := PayloadHash(cmd.OriginalBody, cmd.OffsetMS)
	var duplicate dedupeRecord
	err = read(tx, dedupeBucket, messageKey(cmd.Key), &duplicate)
	if err == nil {
		if originalHash != duplicate.OriginalHash || cmd.OffsetMS != duplicate.MediaOffsetMS {
			return fail(api.CodeConflict, "message ID reused with different original payload", duplicate.Result.Event.OwnerEpoch), nil
		}
		return ApplyResult{Accepted: duplicate.Result}, nil
	}
	if !errors.Is(err, ErrNotFound) {
		return ApplyResult{}, err
	}
	room, err := roomState(tx, cmd.Key.Room)
	if err != nil {
		return ApplyResult{}, err
	}
	if err := checkOwner(room, clock, owner, cmd.OwnerEpoch); err != nil {
		return ApplyResult{Error: err}, nil
	}
	if len(cmd.Body) > MaxBodyBytes || len(cmd.OriginalBody) > MaxBodyBytes {
		return fail(api.CodeBusy, "body exceeds R01 capacity", room.Epoch), nil
	}
	if room.NextSeq > room.ReservedHi || room.NextSeq > MaxSequence || index > MaxSequence {
		return fail(api.CodeBusy, "sequence block exhausted", room.Epoch), nil
	}
	var capacity capacityState
	err = read(tx, metaBucket, capacityKey, &capacity)
	if err != nil && !errors.Is(err, ErrNotFound) {
		return ApplyResult{}, err
	}
	if capacity.Events >= MaxEvents || capacity.PayloadBytes+uint64(len(cmd.Body)) > MaxPayloadBytes {
		return fail(api.CodeBusy, "R01 event capacity exhausted", room.Epoch), nil
	}
	var config Config
	if err := read(tx, metaBucket, configKey, &config); err != nil {
		return ApplyResult{}, err
	}
	viewEpoch := uint64(0)
	if room.CurrentView != nil {
		viewEpoch = room.CurrentView.ViewEpoch
	}
	event := &api.Event{Room: cmd.Key.Room, Seq: room.NextSeq, PrevSeq: room.LastAcceptedSeq, GroupID: config.GroupID, AcceptedIndex: index, OwnerEpoch: room.Epoch, AcceptViewEpoch: viewEpoch, Key: cmd.Key, OriginalHash: originalHash, PayloadHash: PayloadHash(cmd.Body, cmd.OffsetMS), Body: cmd.Body, AcceptedAt: max(serverTimeMS, clock.ServerTimeMS)}
	accepted := &api.AcceptResult{Code: api.CodeAccepted, Event: event}
	clock.ServerTimeMS = event.AcceptedAt
	if err := put(tx, metaBucket, clockKey, clock); err != nil {
		return ApplyResult{}, err
	}
	room.LastAcceptedSeq = event.Seq
	room.NextSeq++
	capacity.Events++
	capacity.PayloadBytes += uint64(len(cmd.Body))
	if err := put(tx, roomsBucket, []byte(cmd.Key.Room), room); err != nil {
		return ApplyResult{}, err
	}
	if err := put(tx, metaBucket, capacityKey, capacity); err != nil {
		return ApplyResult{}, err
	}
	if err := put(tx, dedupeBucket, messageKey(cmd.Key), dedupeRecord{originalHash, cmd.OffsetMS, accepted}); err != nil {
		return ApplyResult{}, err
	}
	if err := put(tx, eventsBucket, indexKey(index), event); err != nil {
		return ApplyResult{}, err
	}
	// 正文只落一次；outbox 和房间序号索引与去重结果同事务持久化。
	if err := tx.Bucket(outboxBucket).Put(indexKey(index), []byte{1}); err != nil {
		return ApplyResult{}, err
	}
	if err := tx.Bucket(roomEventsBucket).Put(roomEventKey(cmd.Key.Room, event.Seq), indexKey(index)); err != nil {
		return ApplyResult{}, err
	}
	return ApplyResult{Accepted: accepted}, nil
}
