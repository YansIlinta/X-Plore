package archive

import (
	"context"
	"errors"
	"time"

	"github.com/YansIlinta/X-Plore/api"
)

const replayDBTimeout = 250 * time.Millisecond

type ReplayRaft interface {
	ReadHead(context.Context, string) (api.ReadHead, error)
	ReadRange(context.Context, api.ReadRangeRequest) (api.ReadRangeResult, error)
}

type Replay struct {
	History HistoryStore
	Raft    ReplayRaft
}

func (r Replay) ReadRange(ctx context.Context, req api.ReadRangeRequest) (api.ReadRangeResult, error) {
	if req.MaxBytes == 0 || req.MaxBytes > 1<<20 {
		return api.ReadRangeResult{}, failure(api.CodeUnavailable, "read budget must be 1..1048576 bytes")
	}
	head, err := r.Raft.ReadHead(ctx, req.Room)
	if err != nil {
		return api.ReadRangeResult{}, err
	}
	target := req.UntilSeq
	if target == 0 {
		target = head.Accepted
	}
	if req.AfterSeq > target {
		return api.ReadRangeResult{}, failure(api.CodeUnavailable, "cursor exceeds range")
	}

	dbCtx, cancelDB := context.WithTimeout(ctx, replayDBTimeout)
	prefix, err := r.History.ReadPrefix(dbCtx, PrefixRequest{Room: req.Room, AfterSeq: req.AfterSeq, UntilSeq: target, MaxBytes: int(req.MaxBytes)})
	cancelDB()
	if err != nil {
		if parentErr := ctx.Err(); parentErr != nil {
			return api.ReadRangeResult{}, parentErr
		}
		if errors.Is(err, context.Canceled) {
			return api.ReadRangeResult{}, err
		}
		if code, ok := errorCode(err); ok && code != api.CodeNeedReplay && code != api.CodeExpired && code != api.CodeUnavailable {
			return api.ReadRangeResult{}, err
		}
		return r.readRetained(ctx, req, target, head)
	}
	result := api.ReadRangeResult{NextCursor: api.Cursor{Room: req.Room, Seq: req.AfterSeq}, UntilSeq: target, Pending: head.Accepted < target}
	var used uint64
	for i := range prefix.Events {
		event := prefix.Events[i]
		if event.Room != req.Room || event.PrevSeq != result.NextCursor.Seq || event.Seq > target {
			return api.ReadRangeResult{}, failure(api.CodeUnavailable, "history returned a non-canonical prefix")
		}
		encoded, marshalErr := EventBytes(event)
		if marshalErr != nil {
			return api.ReadRangeResult{}, marshalErr
		}
		used += uint64(len(encoded))
		result.Events = append(result.Events, event)
		result.NextCursor.Seq = event.Seq
	}
	if used > req.MaxBytes {
		return api.ReadRangeResult{}, failure(api.CodeUnavailable, "history exceeded read budget")
	}
	if result.NextCursor.Seq == target {
		result.Complete = true
		result.Pending = false
		return result, nil
	}
	// 页末尚未到冻结的DB可见截点表示预算分页；直接返回，
	// 避免第二次DB读取改变本次V0。
	visibleTarget := min(prefix.Visible, target)
	if result.NextCursor.Seq != visibleTarget && !(len(result.Events) == 0 && prefix.Visible >= target) {
		return result, nil
	}
	remaining := req.MaxBytes - used
	if remaining == 0 {
		return result, nil
	}
	suffix, err := r.Raft.ReadRange(ctx, api.ReadRangeRequest{Room: req.Room, AfterSeq: result.NextCursor.Seq, UntilSeq: target, MaxBytes: remaining})
	if err != nil {
		if code, ok := errorCode(err); ok && code == api.CodeBusy && len(result.Events) != 0 {
			return result, nil
		}
		return api.ReadRangeResult{}, err
	}
	for i := range suffix.Events {
		if suffix.Events[i].PrevSeq != result.NextCursor.Seq {
			return api.ReadRangeResult{}, failure(api.CodeUnavailable, "raft suffix does not continue history prefix")
		}
		result.Events = append(result.Events, suffix.Events[i])
		result.NextCursor.Seq = suffix.Events[i].Seq
	}
	result.Complete = result.NextCursor.Seq == target
	result.Pending = !result.Complete && head.Accepted < target
	return result, nil
}

func (r Replay) readRetained(ctx context.Context, req api.ReadRangeRequest, target uint64, head api.ReadHead) (api.ReadRangeResult, error) {
	result, err := r.Raft.ReadRange(ctx, api.ReadRangeRequest{Room: req.Room, AfterSeq: req.AfterSeq, UntilSeq: target, MaxBytes: req.MaxBytes})
	if err == nil {
		return result, nil
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return api.ReadRangeResult{}, err
	}
	code, coded := errorCode(err)
	if coded && code != api.CodeNeedReplay && code != api.CodeExpired {
		return api.ReadRangeResult{}, err
	}
	if req.AfterSeq < head.MinAvailable || coded && code == api.CodeExpired {
		return api.ReadRangeResult{}, failure(api.CodeExpired, "history unavailable and raft range expired")
	}
	return api.ReadRangeResult{}, failure(api.CodeUnavailable, "history unavailable and raft range is not retained")
}

func errorCode(err error) (api.Code, bool) {
	var status *api.StatusError
	if errors.As(err, &status) {
		return status.Code, true
	}
	var coded interface{ CodeValue() api.Code }
	if errors.As(err, &coded) {
		return coded.CodeValue(), true
	}
	return "", false
}
