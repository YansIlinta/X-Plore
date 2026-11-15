package raft

import (
	"bytes"
	"errors"
	"reflect"
	"testing"
)

func newTestNode(t *testing.T, id string, hs HardState, entries []Entry, applied uint64) *Node {
	t.Helper()
	n, err := New(Config{ID: id, Peers: []string{"a", "b", "c"}, ElectionTick: 6, HeartbeatTick: 1, Seed: 1}, hs, entries, applied)
	if err != nil {
		t.Fatal(err)
	}
	return n
}
func flush(t *testing.T, n *Node) Ready {
	t.Helper()
	r := n.Ready()
	if r.ID != 0 {
		if err := n.Advance(r.ID); err != nil {
			t.Fatal(err)
		}
	}
	return r
}
func step(t *testing.T, n *Node, m Message) Ready {
	t.Helper()
	if err := n.Step(m); err != nil {
		t.Fatal(err)
	}
	return flush(t, n)
}
func elect(t *testing.T, n *Node) {
	t.Helper()
	n.campaign()
	flush(t, n)
	step(t, n, Message{Type: VoteResponse, From: "b", To: n.id, Term: n.hs.Term, VoteGranted: true})
}
func TestVotePersistenceAndLogFreshness(t *testing.T) {
	n := newTestNode(t, "a", HardState{Term: 2}, []Entry{{Index: 1, Term: 2, Type: EntryCommand}}, 0)
	r := step(t, n, Message{Type: RequestVote, From: "b", To: "a", Term: 3, LastIndex: 9, LastTerm: 1})
	if r.Messages[0].VoteGranted || r.HardState.Term != 3 {
		t.Fatal("older term log granted")
	}
	r = step(t, n, Message{Type: RequestVote, From: "b", To: "a", Term: 3, LastIndex: 1, LastTerm: 2})
	if !r.Messages[0].VoteGranted || r.HardState.Vote != "b" {
		t.Fatal("vote not persisted")
	}
	n = newTestNode(t, "a", n.hs, n.log.entries, 0)
	r = step(t, n, Message{Type: RequestVote, From: "c", To: "a", Term: 3, LastIndex: 1, LastTerm: 2})
	if r.Messages[0].VoteGranted {
		t.Fatal("second vote after restart")
	}
}
func TestAppendConflictHeartbeatAndCommitBound(t *testing.T) {
	entries := []Entry{{Index: 1, Term: 1, Type: EntryCommand}, {Index: 2, Term: 2, Type: EntryCommand}, {Index: 3, Term: 2, Type: EntryCommand}}
	n := newTestNode(t, "a", HardState{Term: 3, Commit: 1}, entries, 1)
	r := step(t, n, Message{Type: AppendEntries, From: "b", To: "a", Term: 3, PrevIndex: 3, PrevTerm: 1, Commit: 3})
	if r.Messages[0].Success || r.Messages[0].ConflictTerm != 2 || r.Messages[0].ConflictIndex != 2 || n.hs.Commit != 1 {
		t.Fatal("heartbeat bypassed matching")
	}
	r = step(t, n, Message{Type: AppendEntries, From: "b", To: "a", Term: 3, PrevIndex: 1, PrevTerm: 1, Commit: 3})
	if n.hs.Commit != 1 || n.log.last() != 3 {
		t.Fatal("short heartbeat committed/truncated unmatched suffix")
	}
	r = step(t, n, Message{Type: AppendEntries, From: "b", To: "a", Term: 3, PrevIndex: 1, PrevTerm: 1, Commit: 2, Entries: []Entry{{Index: 2, Term: 3, Type: EntryCommand, Command: []byte("new")}}})
	if r.TruncateFrom != 2 || n.log.last() != 2 || n.hs.Commit != 2 || len(r.CommittedEntries) != 1 {
		t.Fatal("conflict replacement failed")
	}
}
func TestOnlyCurrentTermMajorityCommits(t *testing.T) {
	n := newTestNode(t, "a", HardState{Term: 2}, []Entry{{Index: 1, Term: 1, Type: EntryCommand}}, 0)
	elect(t, n)
	p := n.progress["b"]
	// 旧任期前缀被多数持有，尚未确认当前任期屏障。
	p.match = 1
	if n.maybeCommit() || n.hs.Commit != 0 {
		t.Fatal("direct old-term commit")
	}
	step(t, n, Message{Type: AppendResponse, From: "b", To: "a", Term: n.hs.Term, RequestID: p.request, Success: true, MatchIndex: 2})
	if n.hs.Commit != 2 || n.applied != 2 {
		t.Fatal("current-term barrier failed to commit prefix")
	}
}
func TestStaleResponsesAndHigherTerm(t *testing.T) {
	n := newTestNode(t, "a", HardState{}, nil, 0)
	elect(t, n)
	old := n.progress["b"].request
	if _, err := n.Propose(EntryCommand, []byte("x"), ""); err != nil {
		t.Fatal(err)
	}
	flush(t, n)
	latest := n.progress["b"].request
	step(t, n, Message{Type: AppendResponse, From: "b", To: "a", Term: n.hs.Term, RequestID: old, Success: true, MatchIndex: 1})
	if n.progress["b"].match != 1 {
		t.Fatal("delayed success lost progress")
	}
	next := n.progress["b"].next
	step(t, n, Message{Type: AppendResponse, From: "b", To: "a", Term: n.hs.Term, RequestID: old, ConflictIndex: 1})
	if n.progress["b"].next != next {
		t.Fatal("old reject regressed progress")
	}
	step(t, n, Message{Type: AppendResponse, From: "b", To: "a", Term: n.hs.Term + 1, RequestID: latest, Success: true, MatchIndex: 2})
	if n.role != Follower || n.hs.Commit != 1 {
		t.Fatal("higher term stale reply did not step down")
	}
}
func TestReadyBarrierAndImmutableCopies(t *testing.T) {
	n, err := New(Config{ID: "a", Peers: []string{"a"}, ElectionTick: 2, HeartbeatTick: 1, Seed: 2}, HardState{}, nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	n.campaign()
	flush(t, n)
	data := []byte("hello")
	_, err = n.Propose(EntryCommand, data, "req")
	if err != nil {
		t.Fatal(err)
	}
	data[0] = 'X'
	r := n.Ready()
	original := n.Ready()
	r.Entries[0].Command[0] = 'Y'
	r.CommittedEntries[0].Command[0] = 'Z'
	r.HardState.Term = 99
	if !reflect.DeepEqual(original, n.Ready()) {
		t.Fatal("Ready aliases state")
	}
	if !errors.Is(n.Tick(), ErrReadyPending) || !errors.Is(n.Step(Message{}), ErrReadyPending) {
		t.Fatal("mutation while pending")
	}
	if _, err = n.Propose(EntryCommand, nil, ""); !errors.Is(err, ErrReadyPending) {
		t.Fatal("proposal while pending")
	}
	if n.Advance(r.ID+1) == nil {
		t.Fatal("accepted wrong batch")
	}
	if n.applied != 1 {
		t.Fatal("applied before acknowledgement")
	}
	if err = n.Advance(r.ID); err != nil {
		t.Fatal(err)
	}
	if n.applied != 2 || !bytes.Equal(n.log.entries[1].Command, []byte("hello")) || n.Ready().ID != 0 {
		t.Fatal("advance failed")
	}
}
func TestRecoveryAndCommittedConflict(t *testing.T) {
	e := []Entry{{Index: 1, Term: 1, Type: EntryCommand, Command: []byte("x")}}
	n := newTestNode(t, "a", HardState{Term: 2, Commit: 1}, e, 0)
	e[0].Command[0] = 'z'
	r := flush(t, n)
	if len(r.CommittedEntries) != 1 || string(r.CommittedEntries[0].Command) != "x" || n.Ready().ID != 0 {
		t.Fatal("recovery application")
	}
	err := n.Step(Message{Type: AppendEntries, From: "b", To: "a", Term: 2, Entries: []Entry{{Index: 1, Term: 2, Type: EntryCommand}}})
	if err == nil || n.log.term(1) != 1 || n.hs.Commit != 1 {
		t.Fatal("committed conflict accepted")
	}
	c := Config{ID: "a", Peers: []string{"a"}, ElectionTick: 2, HeartbeatTick: 1}
	if _, err := New(c, HardState{Term: 1, Commit: 1}, e, 2); err == nil {
		t.Fatal("invalid applied accepted")
	}
	if _, err := New(c, HardState{Term: 1}, []Entry{{Index: 2, Term: 1, Type: EntryCommand}}, 0); err == nil {
		t.Fatal("log gap accepted")
	}
}

func TestDelayedConflictResponseMakesProgress(t *testing.T) {
	entries := []Entry{{Index: 1, Term: 1, Type: EntryCommand}, {Index: 2, Term: 1, Type: EntryCommand}, {Index: 3, Term: 1, Type: EntryCommand}}
	n := newTestNode(t, "a", HardState{Term: 1}, entries, 0)
	elect(t, n)
	old := n.progress["b"].request
	if err := n.Tick(); err != nil {
		t.Fatal(err)
	}
	flush(t, n)
	if n.progress["b"].request != old {
		t.Fatal("heartbeat replaced outstanding request")
	}
	r := step(t, n, Message{Type: AppendResponse, From: "b", To: "a", Term: n.hs.Term, RequestID: old, PrevIndex: 3, ConflictIndex: 1})
	if n.progress["b"].next != 1 || len(r.Messages) != 1 || len(r.Messages[0].Entries) != 4 {
		t.Fatal("delayed rejection starved conflict repair")
	}
	retry := r.Messages[0]
	if err := n.Tick(); err != nil {
		t.Fatal(err)
	}
	flush(t, n)
	step(t, n, Message{Type: AppendResponse, From: "b", To: "a", Term: n.hs.Term, RequestID: retry.RequestID, Success: true, MatchIndex: 4})
	if n.hs.Commit != 4 || n.progress["b"].match != 4 {
		t.Fatal("delayed repair success did not commit")
	}
}

func TestPartitionOldLeaderCannotCommitAndHeals(t *testing.T) {
	ids := []string{"a", "b", "c"}
	nodes := map[string]*Node{}
	for _, id := range ids {
		nodes[id] = newTestNode(t, id, HardState{}, nil, 0)
	}
	queue := []Message{}
	collect := func(id string) { queue = append(queue, flush(t, nodes[id]).Messages...) }
	isolated := ""
	pump := func() {
		for count := 0; len(queue) > 0; count++ {
			if count > 1000 {
				t.Fatal("delivery failed to settle")
			}
			m := queue[0]
			queue = queue[1:]
			if isolated != "" && (m.From == isolated || m.To == isolated) {
				continue
			}
			if err := nodes[m.To].Step(m); err != nil {
				t.Fatal(err)
			}
			collect(m.To)
		}
	}
	nodes["a"].campaign()
	collect("a")
	pump()
	if nodes["a"].role != Leader {
		t.Fatal("initial election failed")
	}
	_, err := nodes["a"].Propose(EntryCommand, []byte("committed-prefix"), "")
	if err != nil {
		t.Fatal(err)
	}
	collect("a")
	pump()
	prefix := cloneEntries(nodes["a"].log.entries[:nodes["a"].hs.Commit])
	oldTerm := nodes["a"].hs.Term
	isolated = "a"
	_, err = nodes["a"].Propose(EntryCommand, []byte("isolated-tail"), "")
	if err != nil {
		t.Fatal(err)
	}
	oldRequest := nodes["a"].progress["b"].request
	collect("a")
	pump()
	// 隔离期间旧 leader 仍认为自己有权写，但没有多数不能提交。
	for i := 0; i < 20; i++ {
		if err := nodes["a"].Tick(); err != nil {
			t.Fatal(err)
		}
		collect("a")
		pump()
	}
	if nodes["a"].hs.Commit != uint64(len(prefix)) {
		t.Fatal("isolated leader committed")
	}
	nodes["b"].campaign()
	collect("b")
	pump()
	if nodes["b"].role != Leader {
		t.Fatal("majority did not elect replacement")
	}
	target, err := nodes["b"].Propose(EntryCommand, []byte("majority-command"), "")
	if err != nil {
		t.Fatal(err)
	}
	collect("b")
	pump()
	if nodes["b"].hs.Commit != target || nodes["c"].hs.Commit != target {
		t.Fatal("majority did not commit")
	}
	before := nodes["b"].hs.Commit
	step(t, nodes["b"], Message{Type: AppendResponse, From: "a", To: "b", Term: oldTerm, RequestID: oldRequest, Success: true, MatchIndex: target + 1})
	if nodes["b"].hs.Commit != before {
		t.Fatal("old-term response advanced commit")
	}
	isolated = ""
	for i := 0; i < 5; i++ {
		if err := nodes["b"].Tick(); err != nil {
			t.Fatal(err)
		}
		collect("b")
		pump()
	}
	for _, id := range ids {
		n := nodes[id]
		if n.hs.Commit != target || n.applied != target || !reflect.DeepEqual(n.log.entries, nodes["b"].log.entries) {
			t.Fatalf("node %s did not heal", id)
		}
		if !reflect.DeepEqual(n.log.entries[:len(prefix)], prefix) {
			t.Fatal("committed prefix changed")
		}
	}
}
