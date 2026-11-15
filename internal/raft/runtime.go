package raft

import (
	"context"
	"errors"
	"time"
)

// Apply 在状态机 goroutine 内顺序调用；恢复先 Restore 快照，再重放已提交后缀。
// FSM 应按 index 幂等处理重放，业务去重也由 FSM 负责。
type RuntimeConfig struct {
	Snapshot     func() (uint64, []byte, error)
	Restore      func(uint64, []byte) error
	Raft         Config
	WALPath      string
	TickInterval time.Duration
	Apply        func(Entry) error
	Transport    *Transport
}
type runtimeRequest struct {
	ctx       context.Context
	message   *Message
	kind      EntryType
	command   []byte
	requestID string
	snapshot  bool
	status    bool
	reply     chan runtimeResult
}
type runtimeResult struct {
	index   uint64
	status  Status
	message Message
	err     error
}
type pendingProposal struct {
	term    uint64
	request runtimeRequest
}
type Runtime struct {
	node     *Node
	storage  *Storage
	config   RuntimeConfig
	requests chan runtimeRequest
	done     chan struct{}
}

var ErrRuntimeStopped = errors.New("raft: runtime stopped")

func NewRuntime(config RuntimeConfig) (*Runtime, error) {
	if config.TickInterval <= 0 {
		return nil, errors.New("raft: tick interval must be positive")
	}
	s, err := OpenStorage(config.WALPath)
	if err != nil {
		return nil, err
	}
	hs, entries := s.Recover()
	snap := s.RecoverSnapshot()
	if snap.Index > 0 && config.Restore == nil {
		return nil, errors.Join(errors.New("raft: snapshot restore callback required"), s.Close())
	}
	n, err := NewWithSnapshot(config.Raft, hs, entries, snap.Index, snap)
	if err != nil {
		return nil, errors.Join(err, s.Close())
	}
	return &Runtime{node: n, storage: s, config: config, requests: make(chan runtimeRequest), done: make(chan struct{})}, nil
}

func (r *Runtime) request(ctx context.Context, req runtimeRequest) (runtimeResult, error) {
	req.ctx, req.reply = ctx, make(chan runtimeResult, 1)
	select {
	case r.requests <- req:
	case <-ctx.Done():
		return runtimeResult{}, ctx.Err()
	case <-r.done:
		return runtimeResult{}, ErrRuntimeStopped
	}
	select {
	case result := <-req.reply:
		return result, result.err
	case <-ctx.Done():
		return runtimeResult{}, ctx.Err()
	case <-r.done:
		return runtimeResult{}, ErrRuntimeStopped
	}
}
func (r *Runtime) Propose(ctx context.Context, command []byte, requestID string) (uint64, error) {
	result, err := r.request(ctx, runtimeRequest{kind: EntryCommand, command: append([]byte(nil), command...), requestID: requestID})
	return result.index, err
}
func (r *Runtime) Barrier(ctx context.Context) (uint64, error) {
	result, err := r.request(ctx, runtimeRequest{kind: EntryBarrier})
	return result.index, err
}
func (r *Runtime) Snapshot(ctx context.Context) (uint64, error) {
	result, err := r.request(ctx, runtimeRequest{snapshot: true})
	return result.index, err
}
func (r *Runtime) Status(ctx context.Context) (Status, error) {
	result, err := r.request(ctx, runtimeRequest{status: true})
	return result.status, err
}
func (r *Runtime) handle(ctx context.Context, m Message) (Message, error) {
	result, err := r.request(ctx, runtimeRequest{message: &m})
	return result.message, err
}
func (r *Runtime) deliver(ctx context.Context, m Message) error {
	_, err := r.handle(ctx, m)
	return err
}

// Run 只调用一次；任何持久化/应用失败均停节点，不释放该批成功响应。
func (r *Runtime) Run(ctx context.Context) (result error) {
	defer close(r.done)
	defer func() { result = errors.Join(result, r.storage.Close()) }()
	defer func() { result = errors.Join(result, r.config.Transport.close()) }()
	pending := make(map[uint64]pendingProposal)
	flush := func(incoming *runtimeRequest) error {
		ready := r.node.Ready()
		if ready.ID == 0 {
			return nil
		}
		if err := r.storage.Save(ready); err != nil {
			return err
		}
		if ready.Snapshot != nil {
			if r.config.Restore == nil {
				return errors.New("raft: snapshot restore callback required")
			}
			if err := r.config.Restore(ready.Snapshot.Index, ready.Snapshot.Data); err != nil {
				return err
			}
		}
		var response Message
		for _, m := range ready.Messages {
			if m.Type == VoteResponse || m.Type == AppendResponse || m.Type == SnapshotResponse {
				response = m
			} else {
				r.config.Transport.send(m)
			}
		}
		for _, e := range ready.CommittedEntries {
			if r.config.Apply != nil {
				if err := r.config.Apply(e); err != nil {
					return err
				}
			}
		}
		if err := r.node.Advance(ready.ID); err != nil {
			return err
		}
		if incoming != nil {
			incoming.reply <- runtimeResult{message: response}
		}
		state := r.node.Status()
		for index, p := range pending {
			if index <= state.Applied {
				p.request.reply <- runtimeResult{index: index}
				delete(pending, index)
			}
		}
		return nil
	}
	if snap := r.storage.RecoverSnapshot(); snap.Index > 0 {
		if err := r.config.Restore(snap.Index, snap.Data); err != nil {
			return err
		}
	}
	// 先完成 WAL 重放，再开放 RPC；恢复中的候选尾部从不交给 Apply。
	if err := flush(nil); err != nil {
		return err
	}
	serverErrors := r.config.Transport.start(ctx, r.handle, r.deliver)
	ticker := time.NewTicker(r.config.TickInterval)
	defer ticker.Stop()
	for {
		var incoming *runtimeRequest
		select {
		case <-ctx.Done():
			return nil
		case err := <-serverErrors:
			return err
		case <-ticker.C:
			if err := r.node.Tick(); err != nil {
				return err
			}
		case req := <-r.requests:
			if err := req.ctx.Err(); err != nil {
				req.reply <- runtimeResult{err: err}
				continue
			}
			if req.snapshot {
				if r.config.Snapshot == nil {
					req.reply <- runtimeResult{err: errors.New("raft: snapshot callback required")}
					continue
				}
				index, data, err := r.config.Snapshot()
				if err != nil {
					req.reply <- runtimeResult{err: err}
					continue
				}
				if index != r.node.applied || index <= r.node.log.base {
					req.reply <- runtimeResult{err: errors.New("raft: snapshot must advance at applied index")}
					continue
				}
				snap := Snapshot{Index: index, Term: r.node.log.term(index), Data: data}
				if err = r.storage.SaveSnapshot(snap); err != nil {
					return err
				}
				if err = r.node.Compact(snap); err != nil {
					return err
				}
				req.reply <- runtimeResult{index: index}
				continue
			}
			if req.status {
				req.reply <- runtimeResult{status: r.node.Status()}
				continue
			}
			if req.message != nil {
				if err := r.node.Step(*req.message); err != nil {
					req.reply <- runtimeResult{err: err}
					continue
				}
				if req.message.Type == RequestVote || req.message.Type == AppendEntries || req.message.Type == InstallSnapshot {
					incoming = &req
				} else {
					req.reply <- runtimeResult{}
				}
			} else {
				index, err := r.node.Propose(req.kind, req.command, req.requestID)
				if err != nil {
					req.reply <- runtimeResult{err: err}
					continue
				}
				pending[index] = pendingProposal{term: r.node.Status().Term, request: req}
			}
		}
		// 先取消旧任期等待者，防止相同 index 被新 leader 的条目替换后误报成功。
		state := r.node.Status()
		for index, p := range pending {
			err := p.request.ctx.Err()
			if err == nil && (state.Role != Leader || state.Term != p.term) {
				err = ErrNotLeader
			}
			if err != nil {
				p.request.reply <- runtimeResult{err: err}
				delete(pending, index)
			}
		}
		if err := flush(incoming); err != nil {
			return err
		}
	}
}
