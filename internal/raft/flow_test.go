package raft

import "testing"

func TestAppendFlowBoundedWindowAndDelayedReply(t *testing.T) {
	n := newTestNode(t, "a", HardState{}, nil, 0)
	n.maxAppendEntries = 2
	n.maxAppendBytes = 140
	elect(t, n)
	request := n.progress["b"].request
	for i := 0; i < 20; i++ {
		if _, err := n.Propose(EntryCommand, []byte("payload"), ""); err != nil {
			t.Fatal(err)
		}
		if r := flush(t, n); len(r.Messages) != 0 {
			t.Fatal("proposal exceeded in-flight window")
		}
	}
	for i := 0; i < 3; i++ {
		if err := n.Tick(); err != nil {
			t.Fatal(err)
		}
		r := flush(t, n)
		for _, m := range r.Messages {
			if m.To == "b" && (m.RequestID != request || len(m.Entries) != 1) {
				t.Fatal("retry replaced or expanded request")
			}
		}
	}
	// 丢弃前几次请求后，迟到响应仍推进；每批持续限制条数与字节。
	for n.progress["b"].match < n.log.last() {
		p := n.progress["b"]
		size := 0
		for _, e := range p.sent.Entries {
			size += 64 + len(e.Command) + len(e.RequestID)
		}
		if len(p.sent.Entries) > 2 || (size > 140 && len(p.sent.Entries) > 1) {
			t.Fatal("append exceeded configured batch limits")
		}
		step(t, n, Message{Type: AppendResponse, From: "b", To: "a", Term: n.hs.Term, RequestID: p.request, Success: true, MatchIndex: p.sentLast})
	}
	if n.hs.Commit != 21 {
		t.Fatalf("catch-up commit=%d", n.hs.Commit)
	}
}

func TestAppendOversizedEntryMakesProgress(t *testing.T) {
	n := newTestNode(t, "a", HardState{}, nil, 0)
	n.maxAppendBytes = 64
	elect(t, n)
	p := n.progress["b"]
	step(t, n, Message{Type: AppendResponse, From: "b", To: "a", Term: n.hs.Term, RequestID: p.request, Success: true, MatchIndex: p.sentLast})
	if _, err := n.Propose(EntryCommand, make([]byte, 200), ""); err != nil {
		t.Fatal(err)
	}
	flush(t, n)
	// 先释放提交广播的心跳，再检查大条目被单独发送。
	p = n.progress["b"]
	if len(p.sent.Entries) == 0 {
		step(t, n, Message{Type: AppendResponse, From: "b", To: "a", Term: n.hs.Term, RequestID: p.request, Success: true, MatchIndex: p.sentLast})
	}
	if len(p.sent.Entries) != 1 || len(p.sent.Entries[0].Command) != 200 {
		t.Fatal("oversized single entry starved")
	}
}
