package lab

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/YansIlinta/X-Plore/api"
	"github.com/YansIlinta/X-Plore/archive"
	"github.com/YansIlinta/X-Plore/fanout"
	"github.com/YansIlinta/X-Plore/internal/raft"
	"github.com/YansIlinta/X-Plore/room"
	"net"
	"net/http"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

type roomServer struct {
	replay     *archive.Replay
	cfg        RoomConfig
	authority  *room.Authority
	runtime    *raft.Runtime
	mu         sync.Mutex
	admissions map[string]bool
	owner      string
	serial     atomic.Uint64
	http2Tail  atomic.Uint64
}

func serveRoom(parent context.Context, cfg Config) error {
	if cfg.Room.ID == "" || cfg.Room.Group == "" || cfg.Room.WAL == "" || cfg.Room.DB == "" || cfg.Room.Peers[cfg.Room.ID] == "" || cfg.Room.Members[cfg.Room.ID] == "" {
		return fmt.Errorf("room id/group/wal/db and own peer/member required")
	}
	if err := loopback(cfg.Room.RaftListen); err != nil {
		return err
	}
	fsm, err := room.Open(cfg.Room.DB, room.Config{GroupID: cfg.Room.Group})
	if err != nil {
		return err
	}
	defer fsm.Close()
	var redisTransport *fanout.RedisTransport
	if cfg.Fanout.Transport == "redis_pubsub" {
		redisTransport, err = fanout.NewRedisTransport(cfg.Fanout.Redis)
		if err != nil {
			return err
		}
		defer redisTransport.Close()
	}
	listener, err := net.Listen("tcp", cfg.Room.RaftListen)
	if err != nil {
		return err
	}
	transport, err := raft.NewTransport(cfg.Room.ID, cfg.Room.Peers, listener)
	if err != nil {
		listener.Close()
		return err
	}
	peers := make([]string, 0, len(cfg.Room.Peers))
	for id := range cfg.Room.Peers {
		peers = append(peers, id)
	}
	sort.Strings(peers)
	runtime, err := raft.NewRuntime(raft.RuntimeConfig{Raft: raft.Config{ID: cfg.Room.ID, Peers: peers, ElectionTick: 20, HeartbeatTick: 2, Seed: int64(len(cfg.Room.ID)) + int64(cfg.Room.ID[0])}, WALPath: cfg.Room.WAL, TickInterval: 20 * time.Millisecond, Transport: transport, Apply: fsm.Apply, Snapshot: fsm.Snapshot, Restore: fsm.Restore})
	if err != nil {
		listener.Close()
		return err
	}
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	raftDone := make(chan error, 1)
	go func() { raftDone <- runtime.Run(ctx); cancel() }()
	authority := room.NewAuthority(runtime, fsm)
	var boot [16]byte
	if _, err = rand.Read(boot[:]); err != nil {
		cancel()
		<-raftDone
		return err
	}
	s := &roomServer{cfg: cfg.Room, authority: authority, runtime: runtime, admissions: make(map[string]bool), owner: fmt.Sprintf("%s-%x", cfg.Room.ID, boot)}
	if cfg.Archive != nil {
		history, db, openErr := openHistory(*cfg.Archive)
		if openErr != nil {
			cancel()
			<-raftDone
			return openErr
		}
		defer db.Close()
		s.replay = &archive.Replay{History: history, Raft: authority}
	}
	var background sync.WaitGroup
	background.Add(1)
	go func() { defer background.Done(); s.tick(ctx) }()
	if redisTransport != nil {
		background.Add(1)
		go func() { defer background.Done(); s.publishCommitted(ctx, fsm, redisTransport) }()
	}
	if cfg.Archive != nil {
		background.Add(1)
		go func() { defer background.Done(); s.exportCommitted(ctx, *cfg.Archive) }()
	}
	mux := http.NewServeMux()
	mux.Handle("/tail", s.tailHandler(room.NewTailSource(authority, fsm)))
	mux.HandleFunc("/health", health)
	mux.HandleFunc("/", s.handle)
	err = serveHTTP(ctx, cfg.Listen, mux)
	cancel()
	background.Wait()
	return errors.Join(err, <-raftDone)
}
func (s *roomServer) requestID() string {
	return fmt.Sprintf("runtime-%s-%d-%d", s.cfg.ID, time.Now().UnixNano(), s.serial.Add(1))
}
func (s *roomServer) append(ctx context.Context, req api.AppendRequest) (*api.AcceptResult, error) {
	s.mu.Lock()
	busy := s.admissions[req.Key.Room]
	if !busy {
		s.admissions[req.Key.Room] = true
	}
	s.mu.Unlock()
	if busy {
		return nil, &api.StatusError{Code: api.CodeBusy, Message: "room admission occupied"}
	}
	defer func() { s.mu.Lock(); delete(s.admissions, req.Key.Room); s.mu.Unlock() }()
	state, err := s.authority.ReadRoom(ctx, req.Key.Room)
	if err != nil {
		return nil, err
	}
	clock, err := s.authority.Clock(ctx)
	if err != nil {
		return nil, err
	}
	owner := s.owner
	if state.Owner == "" || clock.Tick >= state.DeadlineTick {
		lease, err := s.authority.AcquireRoom(ctx, req.Key.Room, owner, s.requestID())
		if err != nil {
			return nil, err
		}
		state.Epoch = lease.Epoch
	} else {
		if state.Owner != owner {
			return nil, &api.StatusError{Code: api.CodeNotOwner, Message: "prior owner lease is still active"}
		}
		if _, err = s.authority.RenewLease(ctx, req.Key.Room, owner, state.Epoch, s.requestID()); err != nil {
			return nil, err
		}
	}
	if state.NextSeq > state.ReservedHi {
		if _, err = s.authority.AllocSeqBlock(ctx, req.Key.Room, owner, state.Epoch, s.requestID()); err != nil {
			return nil, err
		}
	}
	req.OwnerEpoch = state.Epoch
	return s.authority.Accept(ctx, owner, req)
}
func (s *roomServer) handle(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST required", http.StatusMethodNotAllowed)
		return
	}
	var req Request
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 2<<20)).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), requestTimeout)
	defer cancel()
	reply := Reply{Code: api.CodeOK}
	var err error
	switch r.URL.Path {
	case "/status":
		reply.Status, err = s.runtime.Status(ctx)
		reply.HTTP2TailOpens = s.http2Tail.Load()
	case "/append":
		reply.Accepted, err = s.append(ctx, req.Append)
		if err == nil {
			reply.Code = reply.Accepted.Code
		}
	case "/head":
		reply.Head, err = s.authority.ReadHead(ctx, req.Room)
	case "/range":
		if s.replay != nil {
			reply.Range, err = s.replay.ReadRange(ctx, req.Range)
		} else {
			reply.Range, err = s.authority.ReadRange(ctx, req.Range)
		}
	case "/get":
		reply.Accepted, err = s.authority.GetStatus(ctx, req.Key)
	case "/room":
		reply.Room, err = s.authority.ReadRoom(ctx, req.Room)
	case "/scope":
		err = s.authority.RegisterScope(ctx, req.UID, req.Scope, req.Expires, req.RequestID)
	case "/acquire":
		reply.Lease, err = s.authority.AcquireRoom(ctx, req.Room, req.Owner, req.RequestID)
	case "/renew":
		reply.Lease, err = s.authority.RenewLease(ctx, req.Room, req.Owner, req.Epoch, req.RequestID)
	case "/tick":
		err = s.authority.Tick(ctx, req.Expected, time.Now().UnixMilli())
	case "/clock":
		reply.Clock, err = s.authority.Clock(ctx)
	case "/install":
		reply.View, err = s.authority.InstallView(ctx, req.Room, req.Expected, req.Plan)
	case "/retire":
		err = s.authority.RetireView(ctx, req.Room, req.PlanID, req.Targets)
	default:
		http.NotFound(w, r)
		return
	}
	if err != nil {
		reply.Code = api.CodeUnavailable
		reply.Message = err.Error()
		var business *room.Error
		var status *api.StatusError
		if errors.As(err, &business) {
			reply.Code = business.Code
		}
		if errors.As(err, &status) {
			reply.Code = status.Code
		}
		if errors.Is(err, raft.ErrNotLeader) {
			reply.Code = api.CodeNotLeader
		}
		if errors.Is(err, context.DeadlineExceeded) && r.URL.Path == "/append" {
			reply.Code = api.CodeUnknown
		}
		if reply.Code == api.CodeNotLeader || reply.Code == api.CodeNotOwner {
			state, statusErr := s.runtime.Status(ctx)
			if statusErr == nil {
				reply.Hint = s.cfg.Members[state.Leader]
			}
		}
	}
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(reply); err != nil {
		fmt.Printf("lab response: %v\n", err)
	}
}

func (s *roomServer) tailHandler(source fanout.LiveTransport) http.Handler {
	handler := fanout.StreamHandler(source)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.ProtoMajor == 2 && r.Method == http.MethodPost && r.URL.Query().Get("session") == "" {
			s.http2Tail.Add(1)
		}
		handler.ServeHTTP(w, r)
	})
}

// 租约由提交的逻辑时钟推进；follower 不提 tick，重启不复用旧 incarnation。
func (s *roomServer) tick(ctx context.Context) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			step, cancel := context.WithTimeout(ctx, requestTimeout)
			state, err := s.runtime.Status(step)
			if err == nil && state.Role == raft.Leader {
				var clock room.ClockState
				clock, err = s.authority.Clock(step)
				if err == nil {
					err = s.authority.Tick(step, clock.Tick, time.Now().UnixMilli())
				}
			}
			cancel()
			if err != nil && ctx.Err() == nil && !errors.Is(err, raft.ErrNotLeader) {
				fmt.Printf("lab tick: %v\n", err)
			}
		}
	}
}
