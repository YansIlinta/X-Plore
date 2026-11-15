package room

import (
	"bytes"
	"context"
	"errors"
	"io"
	"sync"

	"github.com/YansIlinta/X-Plore/api"
	"github.com/YansIlinta/X-Plore/fanout"
	"github.com/YansIlinta/X-Plore/internal/raft"
	bolt "go.etcd.io/bbolt"
)

type TailSource struct {
	authority *Authority
	fsm       *FSM
}

func NewTailSource(authority *Authority, fsm *FSM) *TailSource {
	return &TailSource{authority: authority, fsm: fsm}
}

type tailStream struct {
	source         *TailSource
	request        fanout.OpenRequest
	ctx            context.Context
	cancel         context.CancelFunc
	mu             sync.Mutex
	cursor, credit uint64
	closed         bool
}

func tailError(code api.Code, message string) error {
	return &api.StatusError{Code: code, Message: message}
}

func tailView(state RoomState, epoch uint64) (*fanout.CommittedView, uint64, bool, error) {
	if state.CurrentView != nil && state.CurrentView.ViewEpoch == epoch {
		return state.CurrentView, state.LastAcceptedSeq, false, nil
	}
	if state.PreviousView != nil && state.PreviousView.ViewEpoch == epoch {
		return state.PreviousView, state.CurrentView.BoundarySeq, true, nil
	}
	return nil, 0, false, tailError(api.CodeViewChanged, "view is not active")
}

// ResolveTailRequest 复用已提交 view 的身份校验，供 direct 与 Redis 适配器共同使用。
func ResolveTailRequest(view *fanout.CommittedView, r fanout.OpenRequest) (fanout.OpenRequest, error) {
	if len(r.Targets) == 0 && r.WorkerID == "" {
		return r, tailError(api.CodeInvalidConfig, "direct stream requires target identity")
	}
	for _, arc := range view.Plan.Arcs {
		if r.Shard != "" && arc.ArcID != r.Shard {
			continue
		}
		if r.WorkerID != "" && (arc.WorkerID != r.WorkerID || arc.WorkerBoot != r.WorkerBoot) {
			continue
		}
		allowed := make(map[fanout.Target]bool, arc.Length)
		ordered := make([]fanout.Target, 0, arc.Length)
		for i := uint32(0); i < arc.Length; i++ {
			target := view.Plan.Snapshot.Targets[(arc.Start+i)%uint32(len(view.Plan.Snapshot.Targets))]
			allowed[target] = true
			ordered = append(ordered, target)
		}
		valid := true
		seen := make(map[fanout.Target]bool, len(r.Targets))
		for _, target := range r.Targets {
			if !allowed[target] || seen[target] {
				valid = false
				break
			}
			seen[target] = true
		}
		if !valid {
			continue
		}
		r.Shard = arc.ArcID
		if len(r.Targets) == 0 {
			r.Targets = ordered
		} else {
			r.Targets = append([]fanout.Target(nil), r.Targets...)
		}
		return r, nil
	}
	return r, tailError(api.CodeViewChanged, "target/boot/lane or worker does not belong to committed arc")
}

func (t *TailSource) Open(ctx context.Context, r fanout.OpenRequest) (fanout.Stream, error) {
	if r.Room == "" || r.CreditBytes == 0 || r.CreditBytes > MaxViewBytes || (r.WorkerID == "") != (r.WorkerBoot == "") {
		return nil, tailError(api.CodeInvalidConfig, "room, bounded credit and complete worker identity required")
	}
	if _, err := t.authority.node.Barrier(ctx); err != nil {
		if errors.Is(err, raft.ErrNotLeader) {
			return nil, tailError(api.CodeNotLeader, err.Error())
		}
		return nil, err
	}
	err := t.fsm.db.View(func(tx *bolt.Tx) error {
		state, err := roomState(tx, r.Room)
		if err != nil {
			return err
		}
		view, upper, _, err := tailView(state, r.ViewEpoch)
		if err != nil {
			return err
		}
		if r.Cursor < view.BoundarySeq || r.Cursor > upper || (r.Cursor != 0 && tx.Bucket(roomEventsBucket).Get(roomEventKey(r.Room, r.Cursor)) == nil) {
			return tailError(api.CodeNeedReplay, "cursor outside retained view chain")
		}
		r, err = ResolveTailRequest(view, r)
		return err
	})
	if err != nil {
		return nil, err
	}
	streamCtx, cancel := context.WithCancel(ctx)
	return &tailStream{source: t, request: r, ctx: streamCtx, cancel: cancel, cursor: r.Cursor, credit: r.CreditBytes}, nil
}

func (s *tailStream) Request() fanout.OpenRequest {
	r := s.request
	r.Targets = append([]fanout.Target(nil), r.Targets...)
	return r
}

func (s *tailStream) next() (fanout.Delivery, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return fanout.Delivery{}, false, io.EOF
	}
	var delivery fanout.Delivery
	found := false
	err := s.source.fsm.db.View(func(tx *bolt.Tx) error {
		state, err := roomState(tx, s.request.Room)
		if err != nil {
			return err
		}
		_, upper, draining, err := tailView(state, s.request.ViewEpoch)
		if err != nil {
			return err
		}
		if draining && s.cursor >= upper {
			return tailError(api.CodeViewChanged, "old view drained to committed boundary")
		}
		cursor := tx.Bucket(roomEventsBucket).Cursor()
		seek := roomEventKey(s.request.Room, s.cursor)
		key, index := cursor.Seek(seek)
		if bytes.Equal(key, seek) {
			key, index = cursor.Next()
		}
		if !bytes.HasPrefix(key, roomEventPrefix(s.request.Room)) {
			return nil
		}
		var event api.Event
		if err := read(tx, eventsBucket, index, &event); err != nil {
			return err
		}
		if event.Seq > upper {
			return nil
		}
		if event.PrevSeq != s.cursor {
			return tailError(api.CodeNeedReplay, "tail cursor is not event predecessor")
		}
		delivery = fanout.Delivery{Event: event, ViewEpoch: s.request.ViewEpoch, Targets: s.request.Targets}
		size := fanout.DeliveryBytes(delivery)
		if size > s.credit {
			return tailError(api.CodeNeedReplay, "tail byte credit exhausted")
		}
		s.credit -= size
		s.cursor = event.Seq
		found = true
		return nil
	})
	return delivery, found, err
}

func (s *tailStream) Recv(ctx context.Context) (fanout.Delivery, error) {
	for {
		if err := ctx.Err(); err != nil {
			return fanout.Delivery{}, err
		}
		if err := s.ctx.Err(); err != nil {
			return fanout.Delivery{}, err
		}
		// 先取得通知代，再读同一事务中的view/事件，避免检查与等待间漏掉提交。
		f := s.source.fsm
		f.notifyMu.Lock()
		wake := f.committed
		f.notifyMu.Unlock()
		d, found, err := s.next()
		if found || err != nil {
			return d, err
		}
		select {
		case <-ctx.Done():
			return fanout.Delivery{}, ctx.Err()
		case <-s.ctx.Done():
			return fanout.Delivery{}, s.ctx.Err()
		case <-wake:
		}
	}
}

func (s *tailStream) Grant(n uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return io.EOF
	}
	if n > s.request.CreditBytes-s.credit {
		return tailError(api.CodeInvalidConfig, "grant exceeds stream byte budget")
	}
	s.credit += n
	return nil
}

func (s *tailStream) Close() error {
	s.mu.Lock()
	s.closed = true
	s.mu.Unlock()
	s.cancel()
	return nil
}

var _ fanout.LiveTransport = (*TailSource)(nil)
var _ fanout.ResolvedStream = (*tailStream)(nil)
