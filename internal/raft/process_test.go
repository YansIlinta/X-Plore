package raft

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"
)

type processConfig struct {
	ID, Listen, HTTP, WAL string
	Peers                 map[string]string
}
type processRead struct {
	Index uint64
	Value string
}

// 复用当前测试二进制启动独立 OS 进程，kill 确实销毁 Runtime/连接/内存 FSM。
func TestRaftProcessHelper(t *testing.T) {
	raw := os.Getenv("RAFT_PROCESS_CONFIG")
	if raw == "" {
		return
	}
	var c processConfig
	if err := json.Unmarshal([]byte(raw), &c); err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", c.Listen)
	if err != nil {
		t.Fatal(err)
	}
	transport, err := NewTransport(c.ID, c.Peers, listener)
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	var value string
	runtime, err := NewRuntime(RuntimeConfig{
		Raft:    Config{ID: c.ID, Peers: []string{"1", "2", "3"}, ElectionTick: 6, HeartbeatTick: 1, Seed: int64(c.ID[0])},
		WALPath: c.WAL, TickInterval: 30 * time.Millisecond, Transport: transport,
		Apply: func(e Entry) error {
			mu.Lock()
			defer mu.Unlock()
			if e.Type == EntryCommand {
				value = string(e.Command)
			}
			return nil
		},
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
	mux := http.NewServeMux()
	mux.HandleFunc("/status", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), time.Second)
		defer cancel()
		s, err := runtime.Status(ctx)
		if err != nil {
			http.Error(w, err.Error(), 503)
			return
		}
		_ = json.NewEncoder(w).Encode(s)
	})
	mux.HandleFunc("/write", func(w http.ResponseWriter, r *http.Request) {
		data, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), 400)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), time.Second)
		defer cancel()
		index, err := runtime.Propose(ctx, data, r.URL.Query().Get("id"))
		if err != nil {
			http.Error(w, err.Error(), 503)
			return
		}
		_ = json.NewEncoder(w).Encode(processRead{Index: index})
	})
	mux.HandleFunc("/read", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), time.Second)
		defer cancel()
		index, err := runtime.Barrier(ctx)
		if err != nil {
			http.Error(w, err.Error(), 503)
			return
		}
		mu.Lock()
		v := value
		mu.Unlock()
		_ = json.NewEncoder(w).Encode(processRead{Index: index, Value: v})
	})
	server := &http.Server{Addr: c.HTTP, Handler: mux, ReadHeaderTimeout: time.Second}
	if err := server.ListenAndServe(); err != nil {
		t.Fatal(err)
	}
}

// 每个来源到目标独占代理；阻断仅影响测试连接，不改宿主防火墙。
type directedProxy struct {
	listener net.Listener
	target   string
	mu       sync.Mutex
	blocked  bool
	conns    map[net.Conn]bool
	done     chan struct{}
}

func newDirectedProxy(t *testing.T, target string) *directedProxy {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &directedProxy{listener: ln, target: target, conns: map[net.Conn]bool{}, done: make(chan struct{})}
	go func() {
		defer close(p.done)
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go p.forward(c)
		}
	}()
	t.Cleanup(func() { p.block(true); _ = p.listener.Close(); <-p.done })
	return p
}
func (p *directedProxy) forward(in net.Conn) {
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
func (p *directedProxy) block(blocked bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.blocked = blocked
	if blocked {
		for c := range p.conns {
			_ = c.Close()
		}
	}
}
func unusedAddress(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	if err = l.Close(); err != nil {
		t.Fatal(err)
	}
	return addr
}

type raftProcess struct {
	config processConfig
	cmd    *exec.Cmd
	log    *os.File
}

func (p *raftProcess) start(t *testing.T) {
	t.Helper()
	data, err := json.Marshal(p.config)
	if err != nil {
		t.Fatal(err)
	}
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	log, err := os.OpenFile(p.config.WAL+".process.log", os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		t.Fatal(err)
	}
	p.log = log
	p.cmd = exec.Command(exe, "-test.run=^TestRaftProcessHelper$", "-test.timeout=120s")
	p.cmd.Env = append(os.Environ(), "RAFT_PROCESS_CONFIG="+string(data))
	p.cmd.Stdout = log
	p.cmd.Stderr = log
	if err = p.cmd.Start(); err != nil {
		t.Fatal(err)
	}
}
func (p *raftProcess) kill(t *testing.T) {
	t.Helper()
	if p.cmd == nil {
		return
	}
	if err := p.cmd.Process.Kill(); err != nil {
		t.Errorf("kill %s: %v", p.config.ID, err)
	}
	err := p.cmd.Wait()
	if err == nil {
		t.Errorf("killed process %s exited successfully", p.config.ID)
	}
	p.cmd = nil
	if err = p.log.Close(); err != nil {
		t.Error(err)
	}
}
func (p *raftProcess) request(path string, body []byte, result any) error {
	ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+p.config.HTTP+path, bytes.NewReader(body))
	if err != nil {
		return err
	}
	response, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		data, _ := io.ReadAll(response.Body)
		return fmt.Errorf("HTTP %d: %s", response.StatusCode, data)
	}
	return json.NewDecoder(response.Body).Decode(result)
}
func processLeader(t *testing.T, nodes []*raftProcess, exclude string) *raftProcess {
	t.Helper()
	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		for _, p := range nodes {
			if p.cmd == nil || p.config.ID == exclude {
				continue
			}
			var s Status
			if p.request("/status", nil, &s) == nil && s.Role == Leader {
				return p
			}
		}
		time.Sleep(40 * time.Millisecond)
	}
	for _, p := range nodes {
		data, _ := os.ReadFile(p.config.WAL + ".process.log")
		t.Logf("node %s log: %s", p.config.ID, data)
	}
	t.Fatal("no process leader within 8s")
	return nil
}
func processWriteRead(t *testing.T, p *raftProcess, value string) {
	t.Helper()
	var written, read processRead
	if err := p.request("/write?id="+value, []byte(value), &written); err != nil {
		t.Fatalf("write node %s: %v", p.config.ID, err)
	}
	if err := p.request("/read", nil, &read); err != nil {
		t.Fatalf("barrier node %s: %v", p.config.ID, err)
	}
	if read.Value != value || read.Index <= written.Index {
		t.Fatalf("stale barrier: wrote %+v value=%s read %+v", written, value, read)
	}
}

func TestProcessKillRestartAndDirectedPartitions(t *testing.T) {
	dir := t.TempDir()
	nodes := make([]*raftProcess, 3)
	for i := range nodes {
		id := strconv.Itoa(i + 1)
		nodes[i] = &raftProcess{config: processConfig{ID: id, Listen: unusedAddress(t), HTTP: unusedAddress(t), WAL: filepath.Join(dir, "raft-"+id+".wal"), Peers: map[string]string{}}}
	}
	proxies := map[string]map[string]*directedProxy{}
	for _, p := range nodes {
		proxies[p.config.ID] = map[string]*directedProxy{}
		for _, target := range nodes {
			if target == p {
				p.config.Peers[target.config.ID] = target.config.Listen
				continue
			}
			proxy := newDirectedProxy(t, target.config.Listen)
			proxies[p.config.ID][target.config.ID] = proxy
			p.config.Peers[target.config.ID] = proxy.listener.Addr().String()
		}
		p.start(t)
		t.Cleanup(func() { p.kill(t) })
	}
	leader := processLeader(t, nodes, "")
	processWriteRead(t, leader, "baseline")
	for _, bidirectional := range []bool{false, true} {
		old := leader
		for from, links := range proxies {
			for to, p := range links {
				p.block(from == old.config.ID || (bidirectional && to == old.config.ID))
			}
		}
		leader = processLeader(t, nodes, old.config.ID)
		value := fmt.Sprintf("partition-%v", bidirectional)
		processWriteRead(t, leader, value)
		var stale processRead
		if err := old.request("/read", nil, &stale); err == nil {
			t.Fatalf("isolated leader answered Barrier: %+v; majority value=%s", stale, value)
		}
		for _, links := range proxies {
			for _, p := range links {
				p.block(false)
			}
		}
		processWriteRead(t, leader, value+"-healed")
		t.Logf("directed partition bidirectional=%v old=%s majority=%s stale Barrier rejected", bidirectional, old.config.ID, leader.config.ID)
	}
	killed := leader
	killed.kill(t)
	leader = processLeader(t, nodes, killed.config.ID)
	processWriteRead(t, leader, "after-kill")
	killed.start(t)
	var latest processRead
	if err := leader.request("/read", nil, &latest); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(8 * time.Second)
	caughtUp := false
	for time.Now().Before(deadline) {
		var s Status
		if killed.request("/status", nil, &s) == nil && s.Applied >= latest.Index {
			caughtUp = true
			break
		}
		time.Sleep(40 * time.Millisecond)
	}
	if !caughtUp {
		t.Fatal("restarted process failed to replay and catch up")
	}
	processWriteRead(t, leader, "after-restart")
	t.Logf("killed/restarted node=%s new leader=%s replay reached index=%d", killed.config.ID, leader.config.ID, latest.Index)
}
