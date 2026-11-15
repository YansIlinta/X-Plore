package raft

import (
	"context"
	"net"
	"strings"
	"testing"
	"time"
)

func TestTransportResponseCorrelation(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	transport, err := NewTransport("2", map[string]string{"1": "127.0.0.1:1", "2": listener.Addr().String()}, listener)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	transport.start(ctx, func(_ context.Context, m Message) (Message, error) {
		switch m.Type {
		case RequestVote:
			if !m.PreVote || m.From != "1" || m.Term != 8 {
				t.Errorf("vote request=%v", m)
			}
			return Message{Type: VoteResponse, Term: 8, VoteGranted: true, PreVote: true}, nil
		case AppendEntries:
			if m.PrevIndex != 4 || len(m.Entries) != 1 || m.Entries[0].RequestID != "client-id" || string(m.Entries[0].Command) != "value" {
				t.Errorf("append request=%v", m)
			}
			return Message{Type: AppendResponse, Term: 8, Success: true, MatchIndex: 5}, nil
		default:
			t.Errorf("unexpected message type %d", m.Type)
			return Message{}, nil
		}
	}, func(context.Context, Message) error { return nil })
	defer func() {
		if err := transport.close(); err != nil {
			t.Error(err)
		}
	}()
	request := Message{Type: AppendEntries, From: "1", To: "2", Term: 8, RequestID: 42, PrevIndex: 4, PrevTerm: 7, Entries: []Entry{{Index: 5, Term: 8, Type: EntryCommand, Command: []byte("value"), RequestID: "client-id"}}}
	response, err := callRaft(ctx, transport.client, listener.Addr().String(), request)
	if err != nil {
		t.Fatal(err)
	}
	if response.RequestID != 42 || response.PrevIndex != 4 || response.From != "2" || response.To != "1" || response.MatchIndex != 5 || !response.Success {
		t.Fatalf("correlation lost: %+v", response)
	}
	response, err = callRaft(ctx, transport.client, listener.Addr().String(), Message{Type: RequestVote, From: "1", To: "2", Term: 8, PreVote: true})
	if err != nil {
		t.Fatal(err)
	}
	if response.Type != VoteResponse || !response.PreVote || !response.VoteGranted {
		t.Fatalf("prevote lost: %+v", response)
	}
	for _, invalid := range []Message{
		{Type: RequestVote, From: "unknown", To: "2"},
		{Type: RequestVote, From: "1", To: "wrong-target"},
		{Type: AppendResponse, From: "1", To: "2"},
	} {
		if _, err := callRaft(ctx, transport.client, listener.Addr().String(), invalid); err == nil || !strings.Contains(err.Error(), "HTTP status 400") {
			t.Fatalf("invalid envelope %+v: %v", invalid, err)
		}
	}
}
