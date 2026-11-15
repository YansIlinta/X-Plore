package raft

import (
	"bytes"
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"
)

func snapshotEntries(n int) []Entry {
	entries := make([]Entry, n)
	for i := range entries {
		entries[i] = Entry{Index: uint64(i + 1), Term: 2, Type: EntryCommand, Command: []byte("retained-body")}
	}
	return entries
}

func TestSnapshotCheckpointCrashPoints(t *testing.T) {
	for _, point := range []string{"half-written", "before-rename", "after-rename", "directory-synced", "success"} {
		t.Run(point, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "wal")
			s, err := OpenStorage(path)
			if err != nil {
				t.Fatal(err)
			}
			hs := HardState{Term: 3, Vote: "a", Commit: 4}
			entries := snapshotEntries(6)
			if err = s.Save(Ready{HardState: &hs, Entries: entries}); err != nil {
				t.Fatal(err)
			}
			crash := errors.New("injected checkpoint crash")
			s.checkpointHook = func(stage string) error {
				if stage == point {
					return crash
				}
				return nil
			}
			snap := Snapshot{Index: 3, Term: 2, Data: []byte("epoch=7;hi=2000;dedupe=original;outbox=body")}
			err = s.SaveSnapshot(snap)
			if point == "success" {
				if err != nil {
					t.Fatal(err)
				}
			} else {
				if !errors.Is(err, crash) {
					t.Fatalf("error=%v", err)
				}
				if !errors.Is(s.Save(Ready{}), crash) {
					t.Fatal("failed checkpoint allowed subsequent writes")
				}
			}
			if err = s.Close(); err != nil {
				t.Fatal(err)
			}
			s, err = OpenStorage(path)
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			gotHS, gotEntries := s.Recover()
			gotSnap := s.RecoverSnapshot()
			if gotHS != hs {
				t.Fatalf("hard state lost: %+v", gotHS)
			}
			switched := point == "after-rename" || point == "directory-synced" || point == "success"
			if switched {
				if !reflect.DeepEqual(gotSnap, snap) || !reflect.DeepEqual(gotEntries, entries[3:]) {
					t.Fatalf("new checkpoint inconsistent: %+v %+v", gotSnap, gotEntries)
				}
			} else if gotSnap.Index != 0 || !reflect.DeepEqual(gotEntries, entries) {
				t.Fatal("partial checkpoint was used")
			}
			next := Entry{Index: 7, Term: 3, Type: EntryCommand, Command: []byte("after-recovery")}
			hs.Commit = 7
			if err = s.Save(Ready{HardState: &hs, Entries: []Entry{next}}); err != nil {
				t.Fatal(err)
			}
			if err = s.Close(); err != nil {
				t.Fatal(err)
			}
			s, err = OpenStorage(path)
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			gotHS, gotEntries = s.Recover()
			if gotHS.Commit != 7 || gotEntries[len(gotEntries)-1].Index != 7 {
				t.Fatal("post-checkpoint suffix not recovered")
			}
		})
	}
}

func TestSnapshotInstallConcurrentSuffixAndStale(t *testing.T) {
	n := newTestNode(t, "b", HardState{Term: 3, Commit: 1}, snapshotEntries(5), 1)
	data := bytes.Repeat([]byte("x"), snapshotChunkSize+19)
	chunk := Message{Type: InstallSnapshot, From: "a", To: "b", Term: 3, Snapshot: &Snapshot{Index: 3, Term: 2}, Checksum: snapshotChecksum(data), Chunk: data[:snapshotChunkSize]}
	r := step(t, n, chunk)
	if r.Snapshot != nil || !r.Messages[0].Success {
		t.Fatal("partial install applied")
	}
	// 安装分块之间收到新日志；匹配快照边界的后缀必须保留。
	r = step(t, n, Message{Type: AppendEntries, From: "a", To: "b", Term: 3, PrevIndex: 5, PrevTerm: 2, Commit: 1, Entries: []Entry{{Index: 6, Term: 3, Type: EntryCommand, Command: []byte("during-install")}}})
	if !r.Messages[0].Success {
		t.Fatal("concurrent append failed")
	}
	chunk.Offset = snapshotChunkSize
	chunk.Chunk = data[snapshotChunkSize:]
	chunk.Done = true
	r = step(t, n, chunk)
	if r.Snapshot == nil || !bytes.Equal(r.Snapshot.Data, data) || n.log.base != 3 || n.log.last() != 6 || len(r.Entries) != 3 {
		t.Fatal("install lost suffix")
	}
	path := filepath.Join(t.TempDir(), "wal")
	s, err := OpenStorage(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err = s.Save(r); err != nil {
		t.Fatal(err)
	}
	snap := s.RecoverSnapshot()
	hs, entries := s.Recover()
	if snap.Index != 3 || hs.Commit != 3 || entries[2].Index != 6 {
		t.Fatal("install not durably coupled to suffix")
	}
	r = step(t, n, Message{Type: AppendEntries, From: "a", To: "b", Term: 3, PrevIndex: 6, PrevTerm: 3, Commit: 6})
	if len(r.CommittedEntries) != 3 {
		t.Fatal("suffix not applied")
	}
	r = step(t, n, chunk)
	if r.Snapshot != nil || n.applied != 6 || n.log.last() != 6 {
		t.Fatal("stale install rolled back FSM")
	}
}

func TestSnapshotInstallConflictingSuffixAndChecksum(t *testing.T) {
	n := newTestNode(t, "b", HardState{Term: 3, Commit: 1}, snapshotEntries(5), 1)
	m := Message{Type: InstallSnapshot, From: "a", To: "b", Term: 3, Snapshot: &Snapshot{Index: 3, Term: 3}, Chunk: []byte("body"), Checksum: snapshotChecksum([]byte("body")), Done: true}
	r := step(t, n, m)
	if r.Snapshot == nil || n.log.last() != 3 || len(r.Entries) != 0 {
		t.Fatal("conflicting suffix retained")
	}
	n = newTestNode(t, "b", HardState{Term: 3}, nil, 0)
	m.Checksum = snapshotChecksum([]byte("wrong"))
	if err := n.Step(m); err == nil {
		t.Fatal("bad checksum accepted")
	}
	if n.log.base != 0 {
		t.Fatal("bad snapshot changed state")
	}
}

func TestSnapshotLaggingFollowerChunkedCatchup(t *testing.T) {
	data := bytes.Repeat([]byte("s"), 5*1024*1024)
	leader := newTestNode(t, "a", HardState{Term: 2, Commit: 5}, snapshotEntries(5), 5)
	if err := leader.Compact(Snapshot{Index: 5, Term: 2, Data: data}); err != nil {
		t.Fatal(err)
	}
	leader.campaign()
	flush(t, leader)
	step(t, leader, Message{Type: VoteResponse, From: "b", To: "a", Term: 3, VoteGranted: true})
	follower := newTestNode(t, "c", HardState{}, nil, 0)
	leader.progress["c"].inflight = false
	leader.progress["c"].next = 1
	leader.sendAppend("c")
	queue := flush(t, leader).Messages
	chunks := 0
	for rounds := 0; len(queue) > 0 && rounds < 200; rounds++ {
		m := queue[0]
		queue = queue[1:]
		if m.To != "c" {
			continue
		}
		if m.Type == InstallSnapshot {
			chunks++
			if len(m.Chunk) > snapshotChunkSize {
				t.Fatal("unbounded RPC chunk")
			}
		}
		response := step(t, follower, m)
		for _, reply := range response.Messages {
			next := step(t, leader, reply)
			queue = append(queue, next.Messages...)
		}
	}
	if chunks < 80 || follower.log.base != 5 || follower.log.last() != 6 || leader.progress["c"].match != 6 || !bytes.Equal(follower.snapshot.Data, data) {
		t.Fatalf("catchup failed chunks=%d follower=%+v leader progress=%+v", chunks, follower.Status(), leader.progress["c"])
	}
}

func TestRuntimeSnapshotRestoreBeforeSuffix(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal")
	for restart := 0; restart < 2; restart++ {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		transport, err := NewTransport("a", map[string]string{"a": listener.Addr().String()}, listener)
		if err != nil {
			t.Fatal(err)
		}
		var applied uint64
		var events []string
		restored := false
		r, err := NewRuntime(RuntimeConfig{Raft: Config{ID: "a", Peers: []string{"a"}, ElectionTick: 3, HeartbeatTick: 1, Seed: 1}, WALPath: path, Transport: transport, TickInterval: time.Millisecond,
			Apply: func(e Entry) error {
				if e.Index != applied+1 {
					return errors.New("non-contiguous FSM apply")
				}
				applied = e.Index
				if e.Type == EntryCommand {
					events = append(events, string(e.Command))
				}
				return nil
			},
			Snapshot: func() (uint64, []byte, error) { return applied, []byte(events[0]), nil },
			Restore: func(index uint64, data []byte) error {
				applied = index
				events = []string{string(data)}
				restored = true
				return nil
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		done := make(chan error, 1)
		go func() { done <- r.Run(ctx) }()
		for {
			state, err := r.Status(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if state.Role == Leader {
				break
			}
			time.Sleep(time.Millisecond)
		}
		if restart == 0 {
			if _, err = r.Propose(ctx, []byte("first"), "1"); err != nil {
				t.Fatal(err)
			}
			if _, err = r.Snapshot(ctx); err != nil {
				t.Fatal(err)
			}
			if _, err = r.Propose(ctx, []byte("suffix"), "2"); err != nil {
				t.Fatal(err)
			}
		}
		cancel()
		if err = <-done; err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(events, []string{"first", "suffix"}) || (restart == 1 && !restored) {
			t.Fatalf("events=%v restored=%v", events, restored)
		}
	}
}

func TestSnapshotCheckpointCorruptionStops(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal")
	s, err := OpenStorage(path)
	if err != nil {
		t.Fatal(err)
	}
	hs := HardState{Term: 2, Commit: 2}
	if err = s.Save(Ready{HardState: &hs, Entries: snapshotEntries(2)}); err != nil {
		t.Fatal(err)
	}
	if err = s.SaveSnapshot(Snapshot{Index: 2, Term: 2, Data: []byte("body")}); err != nil {
		t.Fatal(err)
	}
	if err = s.Close(); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	data[walHeaderSize+5] ^= 1
	if err = os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	if recovered, err := OpenStorage(path); err == nil {
		recovered.Close()
		t.Fatal("corrupt checkpoint accepted")
	}
}

func TestRuntimeSnapshotInstallFailureRecovers(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal")
	want := errors.New("injected FSM restore failure")
	for restart := 0; restart < 2; restart++ {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		transport, err := NewTransport("b", map[string]string{"a": "127.0.0.1:1", "b": listener.Addr().String()}, listener)
		if err != nil {
			t.Fatal(err)
		}
		restored := false
		r, err := NewRuntime(RuntimeConfig{Raft: Config{ID: "b", Peers: []string{"a", "b"}, ElectionTick: 10, HeartbeatTick: 1}, WALPath: path, Transport: transport, TickInterval: time.Second,
			Restore: func(index uint64, data []byte) error {
				if restart == 0 {
					return want
				}
				if index != 4 || string(data) != "durable-fsm" {
					return errors.New("wrong restored snapshot")
				}
				restored = true
				return nil
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		done := make(chan error, 1)
		go func() { done <- r.Run(ctx) }()
		if restart == 0 {
			data := []byte("durable-fsm")
			_, err = r.handle(ctx, Message{Type: InstallSnapshot, From: "a", To: "b", Term: 3, Snapshot: &Snapshot{Index: 4, Term: 2}, Chunk: data, Checksum: snapshotChecksum(data), Done: true})
			if !errors.Is(err, ErrRuntimeStopped) {
				t.Fatalf("failed install response=%v", err)
			}
			if err = <-done; !errors.Is(err, want) {
				t.Fatalf("runtime error=%v", err)
			}
		} else {
			state, err := r.Status(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if state.Applied != 4 {
				t.Fatalf("applied=%d", state.Applied)
			}
			cancel()
			if err = <-done; err != nil {
				t.Fatal(err)
			}
			if !restored {
				t.Fatal("WAL checkpoint was not restored after failed FSM install")
			}
		}
		cancel()
	}
}

func TestTransportLargeSnapshotChunks(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	transport, err := NewTransport("b", map[string]string{"a": "127.0.0.1:1", "b": listener.Addr().String()}, listener)
	if err != nil {
		t.Fatal(err)
	}
	data := bytes.Repeat([]byte("chunked"), 800000)
	checksum := snapshotChecksum(data)
	var restored []byte
	r, err := NewRuntime(RuntimeConfig{Raft: Config{ID: "b", Peers: []string{"a", "b"}, ElectionTick: 10, HeartbeatTick: 1}, WALPath: filepath.Join(t.TempDir(), "wal"), Transport: transport, TickInterval: time.Second, Restore: func(_ uint64, b []byte) error { restored = append([]byte(nil), b...); return nil }})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	done := make(chan error, 1)
	go func() { done <- r.Run(ctx) }()
	for offset := 0; offset < len(data); {
		end := min(offset+snapshotChunkSize, len(data))
		requestID := uint64(offset + 1)
		started := time.Now()
		response, err := callRaft(ctx, transport.client, listener.Addr().String(), Message{Type: InstallSnapshot, From: "a", To: "b", Term: 3, RequestID: requestID, Snapshot: &Snapshot{Index: 4, Term: 2}, Chunk: data[offset:end], Offset: uint64(offset), Done: end == len(data), Checksum: checksum})
		if err != nil {
			cancel()
			<-done
			t.Fatalf("snapshot chunk offset=%d end=%d total=%d elapsed=%s: %v", offset, end, len(data), time.Since(started), err)
		}
		if end == len(data) {
			t.Logf("snapshot bytes=%d final_chunk_bytes=%d durable_install_response=%s", len(data), end-offset, time.Since(started))
		}
		if !response.Success || response.NextOffset != uint64(end) || response.RequestID != requestID || response.Type != SnapshotResponse {
			t.Fatalf("response=%+v", response)
		}
		offset = end
	}
	cancel()
	if err = <-done; err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(restored, data) {
		t.Fatal("large snapshot changed on HTTP wire")
	}
}
