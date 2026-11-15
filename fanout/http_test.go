package fanout

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/YansIlinta/X-Plore/api"
)

func httpEvent(seq, prev uint64) api.Event {
	e := liveEvent(seq, prev)
	e.GroupID = "test-group"
	e.AcceptedIndex = seq
	e.OwnerEpoch = 1
	e.AcceptViewEpoch = 10
	e.Key = api.BusinessKey{Room: e.Room, UID: "test-user", Scope: "test-scope", ClientMsgID: strconv.FormatUint(seq, 10)}
	hash := sha256.Sum256(e.Body)
	e.OriginalHash = base64.StdEncoding.EncodeToString(hash[:])
	e.PayloadHash = e.OriginalHash
	return e
}

func TestHTTP2DirectIncrementalBroadcastCreditAndClose(t *testing.T) {
	memory := NewMemoryLiveTransport(4096, 4)
	handler := StreamHandler(memory).(*streamHandler)
	var protocol atomic.Int64
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		protocol.Store(int64(r.ProtoMajor))
		handler.ServeHTTP(w, r)
	}))
	server.EnableHTTP2 = true
	server.StartTLS()
	defer server.Close()
	transport := NewHTTPTransport(server.URL, server.Client())
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var streams []Stream
	for _, id := range []string{"a", "b"} {
		s, err := transport.Open(ctx, OpenRequest{Room: "r", ViewEpoch: 10, Targets: []Target{{id, "boot", 0}}, CreditBytes: 4096})
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close()
		streams = append(streams, s)
	}
	for _, event := range []api.Event{httpEvent(10, 0), httpEvent(1001, 10), httpEvent(1002, 1001)} {
		memory.Publish(event, 10)
		for _, s := range streams {
			got, err := s.Recv(ctx)
			if err != nil || got.Event.Seq != event.Seq || got.Event.PrevSeq != event.PrevSeq {
				t.Fatalf("got=%+v err=%v", got, err)
			}
			if err := s.Grant(DeliveryBytes(got)); err != nil {
				t.Fatal(err)
			}
		}
	}
	if protocol.Load() != 2 {
		t.Fatalf("actual HTTP protocol=%d", protocol.Load())
	}
	if err := streams[0].Grant(1); err == nil {
		t.Fatal("accepted excessive grant")
	}
	for _, s := range streams {
		s.Close()
	}
	deadline := time.Now().Add(time.Second)
	for {
		handler.mu.Lock()
		n := len(handler.sessions)
		handler.mu.Unlock()
		memory.mu.Lock()
		remaining := len(memory.streams)
		memory.mu.Unlock()
		if n == 0 && remaining == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("leaked sessions=%d source_streams=%d", n, remaining)
		}
		time.Sleep(time.Millisecond)
	}
	t.Log("HTTP/2 direct incremental broadcast delivered=6 ordering_violations=0 duplicate_violations=0; sessions=0")
}

func TestHTTP2ErrorsAndCanceledIdleRecv(t *testing.T) {
	memory := NewMemoryLiveTransport(4096, 2)
	server := httptest.NewUnstartedServer(StreamHandler(memory))
	server.EnableHTTP2 = true
	server.StartTLS()
	defer server.Close()
	transport := NewHTTPTransport(server.URL, server.Client())
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := transport.Open(ctx, OpenRequest{Room: "r", CreditBytes: 4097})
	var status *api.StatusError
	if !errors.As(err, &status) || status.Code != api.CodeInvalidConfig {
		t.Fatalf("open error code lost: %v", err)
	}
	s, err := transport.Open(ctx, OpenRequest{Room: "r", CreditBytes: 4096})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	recvCtx, stop := context.WithTimeout(ctx, 10*time.Millisecond)
	defer stop()
	_, err = s.Recv(recvCtx)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("idle Recv cancellation: %v", err)
	}
}

func TestMemoryCreditIncludesViewEpoch(t *testing.T) {
	memory := NewMemoryLiveTransport(4096, 1)
	ctx := context.Background()
	s, err := memory.Open(ctx, OpenRequest{Room: "r", ViewEpoch: 123456789, CreditBytes: 4096})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	for i := uint64(1); i <= 10; i++ {
		memory.Publish(liveEvent(i, i-1), 123456789)
		d, err := s.Recv(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if err := s.Grant(DeliveryBytes(d)); err != nil {
			t.Fatalf("credit accounting mismatch: %v", err)
		}
	}
}
