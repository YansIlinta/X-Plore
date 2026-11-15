package raft

import (
	"path/filepath"
	"reflect"
	"testing"
)

// 测试驱动器遵守 T03 的顺序：Save 成功后才释放消息、应用并 Advance。
func saveNodeReady(t *testing.T, n *Node, s *Storage) Ready {
	t.Helper()
	r := n.Ready()
	if r.ID != 0 {
		if err := s.Save(r); err != nil {
			t.Fatal(err)
		}
		if err := n.Advance(r.ID); err != nil {
			t.Fatal(err)
		}
	}
	return r
}

func TestStorageNodeVoteAndConflictRecovery(t *testing.T) {
	path := filepath.Join(t.TempDir(), "raft.wal")
	s, err := OpenStorage(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	restart := func() *Node {
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		s, err = OpenStorage(path)
		if err != nil {
			t.Fatal(err)
		}
		hs, entries := s.Recover()
		return newTestNode(t, "a", hs, entries, hs.Commit)
	}
	n := newTestNode(t, "a", HardState{}, nil, 0)
	if err := n.Step(Message{Type: RequestVote, From: "b", To: "a", Term: 1}); err != nil {
		t.Fatal(err)
	}
	r := saveNodeReady(t, n, s)
	if len(r.Messages) != 1 || !r.Messages[0].VoteGranted {
		t.Fatal("expected persisted vote response")
	}
	n = restart()
	if err := n.Step(Message{Type: RequestVote, From: "c", To: "a", Term: 1}); err != nil {
		t.Fatal(err)
	}
	if saveNodeReady(t, n, s).Messages[0].VoteGranted {
		t.Fatal("second vote granted after disk recovery")
	}
	old := []Entry{{Index: 1, Term: 1, Type: EntryCommand, Command: []byte("committed")}, {Index: 2, Term: 1, Type: EntryCommand, Command: []byte("old-tail")}}
	if err := n.Step(Message{Type: AppendEntries, From: "b", To: "a", Term: 1, Entries: old, Commit: 1}); err != nil {
		t.Fatal(err)
	}
	if !saveNodeReady(t, n, s).Messages[0].Success {
		t.Fatal("append failed")
	}
	n = restart()
	if n.Status().Commit != 1 || n.Status().LastIndex != 2 {
		t.Fatal("uncommitted tail treated as committed")
	}
	replacement := Entry{Index: 2, Term: 2, Type: EntryCommand, Command: []byte("replacement")}
	if err := n.Step(Message{Type: AppendEntries, From: "c", To: "a", Term: 2, PrevIndex: 1, PrevTerm: 1, Entries: []Entry{replacement}, Commit: 2}); err != nil {
		t.Fatal(err)
	}
	r = n.Ready()
	if r.TruncateFrom != 2 || n.Status().Applied != 1 {
		t.Fatal("replacement bypassed pending apply boundary")
	}
	if !saveNodeReady(t, n, s).Messages[0].Success {
		t.Fatal("replacement failed")
	}
	n = restart()
	hs, entries := s.Recover()
	if hs != (HardState{Term: 2, Commit: 2}) || !reflect.DeepEqual(entries, []Entry{old[0], replacement}) || n.Status().Applied != 2 {
		t.Fatalf("replacement recovery mismatch: %+v %+v", hs, entries)
	}
}

func TestStorageClusterAllNodesRestart(t *testing.T) {
	dir := t.TempDir()
	ids := []string{"a", "b", "c"}
	nodes := map[string]*Node{}
	stores := map[string]*Storage{}
	for _, id := range ids {
		s, err := OpenStorage(filepath.Join(dir, id+".wal"))
		if err != nil {
			t.Fatal(err)
		}
		stores[id] = s
		nodes[id] = newTestNode(t, id, HardState{}, nil, 0)
	}
	t.Cleanup(func() {
		for _, s := range stores {
			_ = s.Close()
		}
	})
	queue := []Message{}
	collect := func(id string) { queue = append(queue, saveNodeReady(t, nodes[id], stores[id]).Messages...) }
	pump := func() {
		for count := 0; len(queue) > 0; count++ {
			if count > 1000 {
				t.Fatal("durable cluster did not settle")
			}
			m := queue[0]
			queue = queue[1:]
			if err := nodes[m.To].Step(m); err != nil {
				t.Fatal(err)
			}
			collect(m.To)
		}
	}
	nodes["a"].campaign()
	collect("a")
	pump()
	index, err := nodes["a"].Propose(EntryCommand, []byte("durable-accepted"), "request-1")
	if err != nil {
		t.Fatal(err)
	}
	collect("a")
	pump()
	_, want := stores["a"].Recover()
	for _, id := range ids {
		if nodes[id].Status().Applied != index {
			t.Fatalf("node %s did not apply", id)
		}
		if err := stores[id].Close(); err != nil {
			t.Fatal(err)
		}
		s, err := OpenStorage(filepath.Join(dir, id+".wal"))
		if err != nil {
			t.Fatal(err)
		}
		stores[id] = s
		hs, entries := s.Recover()
		if hs.Commit != index || !reflect.DeepEqual(want, entries) {
			t.Fatalf("node %s lost acknowledged prefix", id)
		}
		// FSM 水位置零，验证恢复仅顺序重放已提交条目。
		nodes[id] = newTestNode(t, id, hs, entries, 0)
		r := saveNodeReady(t, nodes[id], s)
		if !reflect.DeepEqual(r.CommittedEntries, want) || nodes[id].Status().Applied != index {
			t.Fatalf("node %s replay mismatch", id)
		}
	}
	nodes["b"].campaign()
	collect("b")
	pump()
	if nodes["b"].Status().Role != Leader {
		t.Fatal("cluster failed to elect after full restart")
	}
	for _, id := range ids {
		_, entries := stores[id].Recover()
		if !reflect.DeepEqual(entries[:len(want)], want) {
			t.Fatalf("node %s changed acknowledged prefix", id)
		}
	}
}
