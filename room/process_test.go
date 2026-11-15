package room

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/YansIlinta/X-Plore/api"
	"github.com/YansIlinta/X-Plore/fanout"
	"github.com/YansIlinta/X-Plore/internal/raft"
)

// 复用旧 reliable-v2 process_test 的独立进程与定向 TCP 代理思路；不修改宿主网络。
type roomProcessConfig struct {
	ID, Listen, HTTP, WAL, DB string
	Peers                     map[string]string
}

type roomProcessRequest struct {
	Owner, RequestID, PlanID string
	Append                   api.AppendRequest
	Expected                 uint64
	Plan                     fanout.CandidatePlan
	Targets                  []RetiredTarget
}

type roomProcessReply struct {
	Error    string
	Code     api.Code
	Status   raft.Status
	Accepted *api.AcceptResult
	Lease    Lease
	Room     RoomState
	View     ViewRecord
	Index    uint64
	Events   []*api.Event
}

// 每个成员拥有独立地址、WAL、bbolt 和 OS 进程；kill 不保留内存 FSM。
func TestRoomProcessHelper(t *testing.T) {
	raw := os.Getenv("XPLORE_PROCESS_CONFIG")
	if raw == "" {
		return
	}
	var config roomProcessConfig
	if err := json.Unmarshal([]byte(raw), &config); err != nil {
		t.Fatal(err)
	}
	fsm, err := Open(config.DB, Config{GroupID: "test-group"})
	if err != nil {
		t.Fatal(err)
	}
	defer fsm.Close()
	listener, err := net.Listen("tcp", config.Listen)
	if err != nil {
		t.Fatal(err)
	}
	transport, err := raft.NewTransport(config.ID, config.Peers, listener)
	if err != nil {
		t.Fatal(err)
	}
	runtime, err := raft.NewRuntime(raft.RuntimeConfig{
		Raft:    raft.Config{ID: config.ID, Peers: []string{"1", "2", "3"}, ElectionTick: 12, HeartbeatTick: 2, Seed: int64(config.ID[0])},
		WALPath: config.WAL, TickInterval: 20 * time.Millisecond, Transport: transport,
		Apply: fsm.Apply, Snapshot: fsm.Snapshot, Restore: fsm.Restore,
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		if err := runtime.Run(ctx); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(2)
		}
	}()
	authority := NewAuthority(runtime, fsm)
	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		var request roomProcessRequest
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), time.Second)
		defer cancel()
		var reply roomProcessReply
		var err error
		switch r.URL.Path {
		case "/status":
			reply.Status, err = runtime.Status(ctx)
		case "/scope":
			err = authority.RegisterScope(ctx, "uid", "scope", 100, "scope-1")
		case "/acquire":
			reply.Lease, err = authority.AcquireRoom(ctx, "room", request.Owner, request.RequestID)
		case "/tick":
			err = authority.Tick(ctx, request.Expected, time.Now().UnixMilli())
		case "/accept", "/accept-drop":
			reply.Accepted, err = authority.Accept(ctx, request.Owner, request.Append)
		case "/room":
			reply.Room, err = authority.ReadRoom(ctx, "room")
		case "/get":
			reply.Accepted, err = authority.GetStatus(ctx, request.Append.Key)
		case "/barrier":
			reply.Index, err = runtime.Barrier(ctx)
		case "/snapshot":
			reply.Index, err = runtime.Snapshot(ctx)
		case "/install":
			reply.View.View, err = authority.InstallView(ctx, "room", request.Expected, request.Plan)
		case "/view":
			reply.View, err = authority.ViewStatus(ctx, "room", request.PlanID)
		case "/retire":
			err = authority.RetireView(ctx, "room", request.PlanID, request.Targets)
			if err == nil {
				reply.Index, err = fsm.Applied()
			}
		case "/inspect":
			reply.Index, err = fsm.Applied()
			if err == nil {
				reply.Events, err = fsm.ListCommitted(0, 100)
			}
		default:
			http.NotFound(w, r)
			return
		}
		if err != nil {
			reply.Error = err.Error()
			var business *Error
			if errors.As(err, &business) {
				reply.Code = business.Code
			}
		}
		if r.URL.Path == "/accept-drop" && err == nil {
			// 提案已经多数持久化并 apply，主动断开 HTTP，客户端拿不到 ACK。
			conn, _, hijackErr := w.(http.Hijacker).Hijack()
			if hijackErr != nil {
				t.Error(hijackErr)
				return
			}
			if err := conn.Close(); err != nil {
				t.Error(err)
			}
			return
		}
		if err := json.NewEncoder(w).Encode(reply); err != nil {
			t.Logf("HTTP response: %v", err)
		}
	})
	server := &http.Server{Addr: config.HTTP, Handler: mux, ReadHeaderTimeout: time.Second}
	if err := server.ListenAndServe(); err != nil {
		t.Fatal(err)
	}
}

type roomDirectedProxy struct {
	listener net.Listener
	target   string
	mu       sync.Mutex
	blocked  bool
	conns    map[net.Conn]bool
	done     chan struct{}
}

func newRoomDirectedProxy(t *testing.T, target string) *roomDirectedProxy {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &roomDirectedProxy{listener: listener, target: target, conns: make(map[net.Conn]bool), done: make(chan struct{})}
	go func() {
		defer close(p.done)
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go p.forward(conn)
		}
	}()
	t.Cleanup(func() {
		p.block(true)
		if err := listener.Close(); err != nil {
			t.Error(err)
		}
		<-p.done
	})
	return p
}

func (p *roomDirectedProxy) forward(in net.Conn) {
	defer in.Close()
	p.mu.Lock()
	if p.blocked {
		p.mu.Unlock()
		return
	}
	p.conns[in] = true
	p.mu.Unlock()
	defer func() { p.mu.Lock(); delete(p.conns, in); p.mu.Unlock() }()
	out, err := net.DialTimeout("tcp", p.target, time.Second)
	if err != nil {
		return
	}
	defer out.Close()
	p.mu.Lock()
	if p.blocked {
		p.mu.Unlock()
		return
	}
	p.conns[out] = true
	p.mu.Unlock()
	defer func() { p.mu.Lock(); delete(p.conns, out); p.mu.Unlock() }()
	copied := make(chan struct{})
	go func() { _, _ = io.Copy(out, in); _ = out.Close(); close(copied) }()
	_, _ = io.Copy(in, out)
	_ = in.Close()
	<-copied
}

func (p *roomDirectedProxy) block(blocked bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.blocked = blocked
	if blocked {
		for conn := range p.conns {
			_ = conn.Close()
		}
	}
}

func roomUnusedAddress(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	return address
}

type roomProcess struct {
	config roomProcessConfig
	cmd    *exec.Cmd
	log    *os.File
}

func (p *roomProcess) start(t *testing.T) {
	t.Helper()
	data, err := json.Marshal(p.config)
	if err != nil {
		t.Fatal(err)
	}
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	p.log, err = os.OpenFile(p.config.WAL+".process.log", os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		t.Fatal(err)
	}
	p.cmd = exec.Command(exe, "-test.run=^TestRoomProcessHelper$", "-test.timeout=120s")
	p.cmd.Env = append(os.Environ(), "XPLORE_PROCESS_CONFIG="+string(data))
	p.cmd.Stdout, p.cmd.Stderr = p.log, p.log
	if err := p.cmd.Start(); err != nil {
		t.Fatal(err)
	}
}

func (p *roomProcess) kill(t *testing.T) {
	t.Helper()
	if p.cmd == nil {
		return
	}
	if err := p.cmd.Process.Kill(); err != nil {
		t.Errorf("kill node %s: %v", p.config.ID, err)
	}
	if err := p.cmd.Wait(); err == nil {
		t.Errorf("killed node %s exited successfully", p.config.ID)
	}
	p.cmd = nil
	if err := p.log.Close(); err != nil {
		t.Error(err)
	}
}

func (p *roomProcess) request(path string, request roomProcessRequest) (roomProcessReply, error) {
	var reply roomProcessReply
	data, err := json.Marshal(request)
	if err != nil {
		return reply, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+p.config.HTTP+path, bytes.NewReader(data))
	if err != nil {
		return reply, err
	}
	response, err := http.DefaultClient.Do(req)
	if err != nil {
		return reply, err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		body, err := io.ReadAll(response.Body)
		if err != nil {
			return reply, err
		}
		return reply, fmt.Errorf("HTTP %d: %s", response.StatusCode, body)
	}
	if err := json.NewDecoder(response.Body).Decode(&reply); err != nil {
		return reply, err
	}
	if reply.Error != "" {
		return reply, errors.New(reply.Error)
	}
	return reply, nil
}

func (p *roomProcess) must(t *testing.T, path string, request roomProcessRequest) roomProcessReply {
	t.Helper()
	reply, err := p.request(path, request)
	if err != nil {
		t.Fatalf("node %s %s: %v", p.config.ID, path, err)
	}
	return reply
}

func roomProcessLeader(t *testing.T, nodes []*roomProcess, exclude string) *roomProcess {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		for _, p := range nodes {
			if p.cmd == nil || p.config.ID == exclude {
				continue
			}
			reply, err := p.request("/status", roomProcessRequest{})
			if err == nil && reply.Status.Role == raft.Leader {
				if _, err := p.request("/barrier", roomProcessRequest{}); err == nil {
					return p
				}
			}
		}
		time.Sleep(30 * time.Millisecond)
	}
	for _, p := range nodes {
		data, err := os.ReadFile(p.config.WAL + ".process.log")
		t.Logf("node %s log (read=%v): %s", p.config.ID, err, data)
	}
	t.Fatal("no majority leader within 10s")
	return nil
}

func newRoomProcessCluster(t *testing.T) ([]*roomProcess, map[string]map[string]*roomDirectedProxy) {
	t.Helper()
	dir := t.TempDir()
	nodes := make([]*roomProcess, 3)
	for i := range nodes {
		id := fmt.Sprint(i + 1)
		nodes[i] = &roomProcess{config: roomProcessConfig{ID: id, Listen: roomUnusedAddress(t), HTTP: roomUnusedAddress(t), WAL: filepath.Join(dir, id+".wal"), DB: filepath.Join(dir, id+".db"), Peers: make(map[string]string)}}
	}
	proxies := make(map[string]map[string]*roomDirectedProxy)
	for _, p := range nodes {
		proxies[p.config.ID] = make(map[string]*roomDirectedProxy)
		for _, target := range nodes {
			if target == p {
				p.config.Peers[target.config.ID] = target.config.Listen
				continue
			}
			proxy := newRoomDirectedProxy(t, target.config.Listen)
			proxies[p.config.ID][target.config.ID] = proxy
			p.config.Peers[target.config.ID] = proxy.listener.Addr().String()
		}
		p.start(t)
		t.Cleanup(func() { p.kill(t) })
	}
	return nodes, proxies
}
