package raft

import (
	"context"
	"errors"
	"net"
	"path/filepath"
	"testing"
	"time"
)

func TestRuntimeReplayAndBarrier(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal")
	for restart := 0; restart < 2; restart++ {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		transport, err := NewTransport("1", map[string]string{"1": listener.Addr().String()}, listener)
		if err != nil {
			t.Fatal(err)
		}
		var commands []Entry
		runtime, err := NewRuntime(RuntimeConfig{Raft: Config{ID: "1", Peers: []string{"1"}, ElectionTick: 3, HeartbeatTick: 1, Seed: 1}, WALPath: path, TickInterval: time.Millisecond, Transport: transport, Apply: func(e Entry) error {
			if e.Type == EntryCommand {
				commands = append(commands, e)
			}
			return nil
		}})
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- runtime.Run(ctx) }()
		deadline, cancelDeadline := context.WithTimeout(context.Background(), time.Second)
		for {
			state, err := runtime.Status(deadline)
			if err != nil {
				t.Fatal(err)
			}
			if state.Role == Leader {
				break
			}
			time.Sleep(time.Millisecond)
		}
		if restart == 0 {
			if _, err := runtime.Propose(deadline, []byte("durable"), "write"); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := runtime.Barrier(deadline); err != nil {
			t.Fatal(err)
		}
		cancelDeadline()
		cancel()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		if len(commands) != 1 || string(commands[0].Command) != "durable" {
			t.Fatalf("restart %d commands=%v", restart, commands)
		}
	}
}

func TestRuntimeApplyFailureStops(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	transport, err := NewTransport("1", map[string]string{"1": listener.Addr().String()}, listener)
	if err != nil {
		t.Fatal(err)
	}
	want := errors.New("injected apply failure")
	runtime, err := NewRuntime(RuntimeConfig{Raft: Config{ID: "1", Peers: []string{"1"}, ElectionTick: 3, HeartbeatTick: 1, Seed: 1}, WALPath: filepath.Join(t.TempDir(), "wal"), TickInterval: time.Millisecond, Transport: transport, Apply: func(Entry) error { return want }})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := runtime.Run(ctx); !errors.Is(err, want) {
		t.Fatalf("got %v, want %v", err, want)
	}
	if _, err := runtime.Barrier(ctx); !errors.Is(err, ErrRuntimeStopped) {
		t.Fatalf("stopped barrier=%v", err)
	}
}

func TestRuntimePendingLeadershipLossAndCancellation(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	transport, err := NewTransport("1", map[string]string{"1": listener.Addr().String(), "2": "127.0.0.1:1", "3": "127.0.0.1:1"}, listener)
	if err != nil {
		t.Fatal(err)
	}
	runtime, err := NewRuntime(RuntimeConfig{Raft: Config{ID: "1", Peers: []string{"1", "2", "3"}, ElectionTick: 100, HeartbeatTick: 1, Seed: 1}, WALPath: filepath.Join(t.TempDir(), "wal"), TickInterval: 10 * time.Millisecond, Transport: transport})
	if err != nil {
		t.Fatal(err)
	}
	// 无多数派的 leader 保留未提交请求，测试任期切换与调用者取消。
	runtime.node.hs.Term = 1
	runtime.node.becomeLeader()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- runtime.Run(ctx) }()
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()
	deadline, stop := context.WithTimeout(context.Background(), time.Second)
	defer stop()
	callCtx, callCancel := context.WithCancel(deadline)
	proposal := make(chan error, 1)
	go func() { _, err := runtime.Propose(callCtx, []byte("cancelled"), "cancel"); proposal <- err }()
	for {
		state, err := runtime.Status(deadline)
		if err != nil {
			t.Fatal(err)
		}
		if state.LastIndex >= 2 {
			break
		}
		time.Sleep(time.Millisecond)
	}
	callCancel()
	if err := <-proposal; !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled proposal: %v", err)
	}
	go func() { _, err := runtime.Propose(deadline, []byte("old-term"), "old"); proposal <- err }()
	for {
		state, err := runtime.Status(deadline)
		if err != nil {
			t.Fatal(err)
		}
		if state.LastIndex >= 3 {
			break
		}
		time.Sleep(time.Millisecond)
	}
	if _, err := runtime.handle(deadline, Message{Type: RequestVote, From: "2", To: "1", Term: 2, LastIndex: 3, LastTerm: 1}); err != nil {
		t.Fatal(err)
	}
	if err := <-proposal; !errors.Is(err, ErrNotLeader) {
		t.Fatalf("old-term proposal: %v", err)
	}
	if _, err := runtime.Barrier(deadline); !errors.Is(err, ErrNotLeader) {
		t.Fatalf("follower barrier: %v", err)
	}
}
