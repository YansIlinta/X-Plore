package room

import (
	"context"
	"github.com/YansIlinta/X-Plore/api"
	"github.com/YansIlinta/X-Plore/archive"
	"github.com/YansIlinta/X-Plore/fanout"
	"time"
)

type Authority struct {
	node RaftNode
	fsm  *FSM
}

func NewAuthority(node RaftNode, fsm *FSM) *Authority { return &Authority{node: node, fsm: fsm} }

// Propose 成功只代表日志已应用；ACK 必须取该 index 的持久业务结果。
func (a *Authority) propose(ctx context.Context, cmd Command) (ApplyResult, error) {
	data, err := Encode(cmd)
	if err != nil {
		return ApplyResult{}, err
	}
	index, err := a.node.Propose(ctx, data, cmd.RequestID)
	if err != nil {
		return ApplyResult{}, err
	}
	result, err := a.fsm.Result(index)
	if err != nil {
		return ApplyResult{}, err
	}
	if result.Error != nil {
		return ApplyResult{}, result.Error
	}
	return result, nil
}
func (a *Authority) AcquireRoom(ctx context.Context, room, owner, requestID string) (Lease, error) {
	result, err := a.propose(ctx, Command{Kind: "acquire", Room: room, Owner: owner, RequestID: requestID})
	if err != nil {
		return Lease{}, err
	}
	return *result.Lease, nil
}
func (a *Authority) RenewLease(ctx context.Context, room, owner string, epoch uint64, requestID string) (Lease, error) {
	result, err := a.propose(ctx, Command{Kind: "renew", Room: room, Owner: owner, Epoch: epoch, RequestID: requestID})
	if err != nil {
		return Lease{}, err
	}
	return *result.Lease, nil
}
func (a *Authority) AllocSeqBlock(ctx context.Context, room, owner string, epoch uint64, requestID string) (SeqBlock, error) {
	result, err := a.propose(ctx, Command{Kind: "alloc", Room: room, Owner: owner, Epoch: epoch, RequestID: requestID})
	if err != nil {
		return SeqBlock{}, err
	}
	return *result.Block, nil
}
func (a *Authority) Accept(ctx context.Context, owner string, req api.AppendRequest) (*api.AcceptResult, error) {
	if _, err := a.node.Barrier(ctx); err != nil {
		return nil, err
	}
	existing, err := a.fsm.Admission(req)
	if err != nil || existing != nil {
		return existing, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	result, err := a.propose(ctx, Command{Kind: "accept", Owner: owner, Accept: &req, ServerTimeMS: time.Now().UnixMilli()})
	return result.Accepted, err
}
func (a *Authority) RegisterScope(ctx context.Context, uid, scope string, expiresTick uint64, requestID string) error {
	_, err := a.propose(ctx, Command{Kind: "scope", UID: uid, ScopeID: scope, ExpiresTick: expiresTick, RequestID: requestID})
	return err
}
func (a *Authority) Tick(ctx context.Context, expectedTick uint64, serverTimeMS int64) error {
	_, err := a.propose(ctx, Command{Kind: "tick", ExpectedTick: expectedTick, ServerTimeMS: serverTimeMS})
	return err
}
func (a *Authority) InstallView(ctx context.Context, room string, expected uint64, plan fanout.CandidatePlan) (fanout.CommittedView, error) {
	result, err := a.propose(ctx, Command{Kind: "install_view", Room: room, ExpectedView: expected, Plan: &plan})
	if err != nil {
		return fanout.CommittedView{}, err
	}
	return *result.View, nil
}
func (a *Authority) RetireView(ctx context.Context, room, planID string, targets []RetiredTarget) error {
	_, err := a.propose(ctx, Command{Kind: "retire_view", Room: room, PlanID: planID, RetiredTargets: targets})
	return err
}
func (a *Authority) ViewStatus(ctx context.Context, room, planID string) (ViewRecord, error) {
	if _, err := a.node.Barrier(ctx); err != nil {
		return ViewRecord{}, err
	}
	return a.fsm.ViewStatus(room, planID)
}
func (a *Authority) GetStatus(ctx context.Context, key api.BusinessKey) (*api.AcceptResult, error) {
	if _, err := a.node.Barrier(ctx); err != nil {
		return nil, err
	}
	return a.fsm.GetStatus(key)
}
func (a *Authority) ReadRoom(ctx context.Context, room string) (RoomState, error) {
	if _, err := a.node.Barrier(ctx); err != nil {
		return RoomState{}, err
	}
	return a.fsm.ReadRoom(room)
}
func (a *Authority) Clock(ctx context.Context) (ClockState, error) {
	if _, err := a.node.Barrier(ctx); err != nil {
		return ClockState{}, err
	}
	return a.fsm.Clock()
}
func (a *Authority) ListCommitted(ctx context.Context, afterIndex uint64, limit int) ([]*api.Event, error) {
	if _, err := a.node.Barrier(ctx); err != nil {
		return nil, err
	}
	return a.fsm.ListCommitted(afterIndex, limit)
}

func (a *Authority) Published(ctx context.Context) (archive.PublishCheckpoint, error) {
	if _, err := a.node.Barrier(ctx); err != nil {
		return archive.PublishCheckpoint{}, err
	}
	return a.fsm.Published()
}

func (a *Authority) AdvancePublished(ctx context.Context, from, next archive.PublishCheckpoint) error {
	_, err := a.propose(ctx, Command{Kind: "advance_published", PublishedFrom: &from, PublishedNext: &next})
	return err
}
func (a *Authority) ReadHead(ctx context.Context, room string) (api.ReadHead, error) {
	if _, err := a.node.Barrier(ctx); err != nil {
		return api.ReadHead{}, err
	}
	return a.fsm.ReadHead(room)
}
func (a *Authority) ReadRange(ctx context.Context, req api.ReadRangeRequest) (api.ReadRangeResult, error) {
	if _, err := a.node.Barrier(ctx); err != nil {
		return api.ReadRangeResult{}, err
	}
	return a.fsm.ReadRange(req)
}
