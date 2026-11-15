package edge

import (
	"encoding/json"
	"log/slog"

	"github.com/YansIlinta/X-Plore/api"
	"github.com/YansIlinta/X-Plore/room"
)

func (s *Server) startCounters() {
	if s.config.CounterStore == nil {
		return
	}
	boot, _ := json.Marshal([]string{s.config.Target.EdgeID, s.config.Target.EdgeBoot})
	s.counters = room.NewCounterAggregator(s.config.CounterStore, string(boot), s.config.OnlineTTL)
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		s.counters.Run(s.ctx, s.config.CounterInterval, func(err error) {
			s.counterFailures.Add(1)
			slog.Error("edge counter flush failed", "error", err)
		})
	}()
}

// AddLikes 只入本地聚合，不扩展当前弹幕 wire 协议，也不等待 Redis。
func (s *Server) AddLikes(room string, delta uint64) error {
	if s.counters == nil {
		return &api.StatusError{Code: api.CodeUnsupported, Message: "counter store is not configured"}
	}
	s.counters.AddLikes(room, delta)
	return nil
}
