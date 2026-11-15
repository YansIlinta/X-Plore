package lab

import (
	"context"
	"fmt"
	"time"

	"github.com/YansIlinta/X-Plore/api"
	"github.com/YansIlinta/X-Plore/fanout"
	"github.com/YansIlinta/X-Plore/internal/raft"
	"github.com/YansIlinta/X-Plore/room"
)

type redisSource struct {
	transport *fanout.RedisTransport
	backend   *Backend
}

func (s *redisSource) Open(ctx context.Context, request fanout.OpenRequest) (fanout.Stream, error) {
	reply, err := s.backend.Call(ctx, "/room", Request{Room: request.Room})
	if err != nil {
		return nil, err
	}
	view := reply.Room.CurrentView
	if view == nil || view.ViewEpoch != request.ViewEpoch {
		return nil, &api.StatusError{Code: api.CodeViewChanged, Message: "Redis subscription view is no longer current"}
	}
	if request.Cursor < view.BoundarySeq || request.Cursor > reply.Room.LastAcceptedSeq {
		return nil, &api.StatusError{Code: api.CodeNeedReplay, Message: "Redis cursor outside committed view"}
	}
	request, err = room.ResolveTailRequest(view, request)
	if err != nil {
		return nil, err
	}
	return s.transport.Open(ctx, request)
}

// publishCommitted 独立扫描已提交 FSM；Redis 的超时、掉线和广播成本都不进入 ACK 路径。
func (s *roomServer) publishCommitted(ctx context.Context, fsm *room.FSM, transport *fanout.RedisTransport) {
	var cursor uint64
	tick := time.NewTicker(250 * time.Millisecond)
	defer tick.Stop()
	for {
		wake := fsm.CommittedChanges()
		step, cancel := context.WithTimeout(ctx, requestTimeout)
		status, err := s.runtime.Status(step)
		cancel()
		if err == nil && status.Role == raft.Leader {
			var events []*api.Event
			events, err = fsm.ListCommitted(cursor, 128)
			for _, event := range events {
				if ctx.Err() != nil {
					return
				}
				publishCtx, stop := context.WithTimeout(ctx, requestTimeout)
				publishErr := transport.Publish(publishCtx, *event)
				stop()
				// Pub/Sub 失败不重复接纳或滞留正文；缺口/静默尾帧交给现有 Replay。
				cursor = event.AcceptedIndex
				if publishErr != nil && ctx.Err() == nil {
					fmt.Printf("lab redis publish: %v\n", publishErr)
				}
			}
			if len(events) == 128 {
				continue
			}
		} else if err == nil {
			cursor, err = fsm.Applied()
		}
		if err != nil && ctx.Err() == nil {
			fmt.Printf("lab redis committed scan: %v\n", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-wake:
		case <-tick.C:
		}
	}
}
