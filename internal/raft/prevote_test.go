package raft

import "testing"

func TestPreVoteIsolatedFollowerDoesNotDisruptLeader(t *testing.T) {
	nodes := map[string]*Node{}
	for _, id := range []string{"a", "b", "c"} {
		nodes[id] = newTestNode(t, id, HardState{}, nil, 0)
	}
	isolated := ""
	queue := []Message{}
	pump := func() {
		for len(queue) > 0 {
			m := queue[0]
			queue = queue[1:]
			if m.From == isolated || m.To == isolated {
				continue
			}
			queue = append(queue, step(t, nodes[m.To], m).Messages...)
		}
	}
	nodes["a"].campaign()
	queue = append(queue, flush(t, nodes["a"]).Messages...)
	pump()
	term := nodes["a"].hs.Term
	isolated = "c"
	for round := 0; round < 100; round++ {
		for _, id := range []string{"a", "b", "c"} {
			if err := nodes[id].Tick(); err != nil {
				t.Fatal(err)
			}
			queue = append(queue, flush(t, nodes[id]).Messages...)
		}
		pump()
	}
	if nodes["c"].hs.Term != term {
		t.Fatal("isolated pre-vote inflated term")
	}
	isolated = ""
	for round := 0; round < 30; round++ {
		for _, id := range []string{"a", "b", "c"} {
			if err := nodes[id].Tick(); err != nil {
				t.Fatal(err)
			}
			queue = append(queue, flush(t, nodes[id]).Messages...)
		}
		pump()
		if nodes["a"].role != Leader || nodes["a"].hs.Term != term {
			t.Fatal("healed minority disrupted healthy leader")
		}
	}
}

func TestCheckQuorumStepsDownWithinElectionTick(t *testing.T) {
	n := newTestNode(t, "a", HardState{}, nil, 0)
	elect(t, n)
	for i := 0; i < n.electionTick; i++ {
		if err := n.Tick(); err != nil {
			t.Fatal(err)
		}
		flush(t, n)
	}
	if n.role != Follower {
		t.Fatal("isolated leader retained leadership")
	}
	if _, err := n.Propose(EntryBarrier, nil, ""); err != ErrNotLeader {
		t.Fatalf("isolated barrier: %v", err)
	}
}

func TestPreVoteLeavesDurableStateAndTimerUntouched(t *testing.T) {
	n := newTestNode(t, "a", HardState{Term: 4, Vote: "b"}, nil, 0)
	n.elapsed = 3
	r := step(t, n, Message{Type: RequestVote, PreVote: true, From: "c", To: "a", Term: 90})
	if n.hs != (HardState{Term: 4, Vote: "b"}) || n.elapsed != 3 || r.HardState != nil || !r.Messages[0].VoteGranted || !r.Messages[0].PreVote {
		t.Fatal("pre-vote changed durable state/timer")
	}
	n.leader = "b"
	r = step(t, n, Message{Type: RequestVote, PreVote: true, From: "c", To: "a", Term: 90})
	if r.Messages[0].VoteGranted {
		t.Fatal("pre-vote granted during active leader lease")
	}
}
