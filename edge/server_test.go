package edge_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/YansIlinta/X-Plore/api"
	"github.com/YansIlinta/X-Plore/client"
	"github.com/YansIlinta/X-Plore/edge"
	"github.com/YansIlinta/X-Plore/fanout"
	"github.com/gorilla/websocket"
)

type backend struct {
	mu        sync.Mutex
	events    []api.Event
	view      uint64
	calls     int
	appendErr error
}

func (b *backend) event(seq uint64) api.Event {
	b.mu.Lock()
	defer b.mu.Unlock()
	prev := uint64(0)
	if len(b.events) > 0 {
		prev = b.events[len(b.events)-1].Seq
	}
	e := api.Event{Room: "r", Seq: seq, PrevSeq: prev, GroupID: "g", AcceptedIndex: seq, OwnerEpoch: 1, AcceptViewEpoch: b.view, Key: api.BusinessKey{Room: "r", UID: "u", Scope: "s", ClientMsgID: fmt.Sprint(seq)}, OriginalHash: "YQ==", PayloadHash: "Yg==", Body: []byte("body")}
	b.events = append(b.events, e)
	return e
}
func (b *backend) Append(_ context.Context, r api.AppendRequest) (api.AcceptResult, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.calls++
	if b.appendErr != nil {
		return api.AcceptResult{}, b.appendErr
	}
	if !bytes.Equal(r.OriginalBody, r.Body) || r.OwnerEpoch != 0 {
		return api.AcceptResult{}, fmt.Errorf("untrusted canonical fields escaped Edge")
	}
	return api.AcceptResult{Code: api.CodeAccepted}, nil
}
func (b *backend) ReadHead(_ context.Context, room string) (api.ReadHead, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	head := api.ReadHead{Room: room, ViewEpoch: b.view}
	if len(b.events) > 0 {
		head.Accepted = b.events[len(b.events)-1].Seq
		head.MinAvailable = b.events[0].Seq
	}
	return head, nil
}
func (b *backend) ReadRange(_ context.Context, r api.ReadRangeRequest) (api.ReadRangeResult, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	result := api.ReadRangeResult{NextCursor: api.Cursor{Room: r.Room, Seq: r.AfterSeq}, UntilSeq: r.UntilSeq}
	var used uint64
	for _, e := range b.events {
		if e.Seq <= r.AfterSeq || e.Seq > r.UntilSeq {
			continue
		}
		data, _ := json.Marshal(e)
		if used+uint64(len(data)) > r.MaxBytes {
			break
		}
		used += uint64(len(data))
		result.Events = append(result.Events, e)
		result.NextCursor.Seq = e.Seq
	}
	result.Complete = result.NextCursor.Seq == r.UntilSeq
	return result, nil
}
func setup(t *testing.T, b *backend, live fanout.LiveTransport, cfg edge.Config) (*httptest.Server, *edge.Server) {
	t.Helper()
	cfg.Target = fanout.Target{EdgeID: "e", EdgeBoot: "boot"}
	if cfg.BatchWindow == 0 {
		cfg.BatchWindow = 5 * time.Millisecond
	}
	if cfg.PollInterval == 0 {
		cfg.PollInterval = 30 * time.Millisecond
	}
	cfg.WriteTimeout = time.Second
	srv, err := edge.New(cfg, b, live)
	if err != nil {
		t.Fatal(err)
	}
	httpSrv := httptest.NewServer(srv)
	t.Cleanup(func() { _ = srv.Close(); httpSrv.Close() })
	return httpSrv, srv
}
func dial(t *testing.T, s *httptest.Server, cursor api.Cursor) *client.Client {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	c, err := client.Dial(ctx, "ws"+strings.TrimPrefix(s.URL, "http")+"/ws", nil, cursor)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}
func next(t *testing.T, c *client.Client, want uint64) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	e, err := c.Next(ctx)
	if err != nil || e.Seq != want {
		t.Fatalf("seq=%d want=%d err=%v", e.Seq, want, err)
	}
}
func TestJoinReconnectSilentTailAndViewHole(t *testing.T) {
	b := &backend{view: 1}
	b.event(10)
	live := fanout.NewMemoryLiveTransport(1<<20, 16)
	s, _ := setup(t, b, live, edge.Config{})
	c := dial(t, s, api.Cursor{Room: "r"})
	if c.Cursor().Seq != 0 {
		t.Fatal("join/queued frame advanced displayed cursor")
	}
	next(t, c, 10)
	b.mu.Lock()
	b.view = 2
	b.mu.Unlock()
	b.event(1001)
	// 末帧不 Publish，房间永久静默时仍必须补到10→1001。
	next(t, c, 1001)
	if c.LastMode != "REPLAY" {
		t.Fatal("silent tail did not use Replay")
	}
	cursor := c.Cursor()
	_ = c.Close()
	b.event(1002)
	resumed := dial(t, s, cursor)
	next(t, resumed, 1002)
	if resumed.Cursor().Seq != 1002 {
		t.Fatal("reconnect cursor incomplete")
	}
}

type openSignal struct {
	fanout.LiveTransport
	opened chan struct{}
	once   sync.Once
}

func (s *openSignal) Open(ctx context.Context, r fanout.OpenRequest) (fanout.Stream, error) {
	st, err := s.LiveTransport.Open(ctx, r)
	if err == nil {
		s.once.Do(func() { close(s.opened) })
	}
	return st, err
}
func TestLiveSharedRoomAndTailRepair(t *testing.T) {
	b := &backend{view: 1}
	mem := fanout.NewMemoryLiveTransport(1<<20, 16)
	live := &openSignal{LiveTransport: mem, opened: make(chan struct{})}
	s, _ := setup(t, b, live, edge.Config{PollInterval: 500 * time.Millisecond})
	a := dial(t, s, api.Cursor{Room: "r"})
	other := dial(t, s, api.Cursor{Room: "r"})
	select {
	case <-live.opened:
	case <-time.After(time.Second):
		t.Fatal("live stream not opened")
	}
	e := b.event(1)
	mem.Publish(e, 1)
	next(t, a, 1)
	next(t, other, 1)
	if a.LastMode != "LIVE" || other.LastMode != "LIVE" {
		t.Fatal("delivery came solely from Replay")
	}
	b.event(2)
	next(t, a, 2)
	next(t, other, 2)
}
func TestHTTPSendIdentityDefaultAndUnknown(t *testing.T) {
	b := &backend{}
	identity := func(*http.Request) (edge.Identity, error) { return edge.Identity{UID: "u", Scope: "s"}, nil }
	s, _ := setup(t, b, nil, edge.Config{Authenticate: identity})
	req := api.AppendRequest{Key: api.BusinessKey{Room: "r", UID: "u", Scope: "s", ClientMsgID: "same"}, OriginalBody: []byte("body"), Body: []byte("forged"), OwnerEpoch: 99}
	post := func(r api.AppendRequest) api.AcceptResult {
		t.Helper()
		body, _ := json.Marshal(r)
		resp, err := http.Post(s.URL+"/send", "application/json", bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var result api.AcceptResult
		if err = json.NewDecoder(resp.Body).Decode(&result); err != nil {
			t.Fatal(err)
		}
		return result
	}
	if got := post(req); got.Code != api.CodeAccepted {
		t.Fatal(got)
	}
	req.Key.UID = "victim"
	if got := post(req); got.Code != api.CodeScopeExpired {
		t.Fatal(got)
	}
	b.mu.Lock()
	if b.calls != 1 {
		t.Fatal("spoof reached Append")
	}
	b.appendErr = context.DeadlineExceeded
	b.mu.Unlock()
	req.Key.UID = "u"
	if got := post(req); got.Code != api.CodeUnknown {
		t.Fatal(got)
	}
}
func TestWSSendSwitchUsesSameAppendPath(t *testing.T) {
	for _, path := range []string{"http_post", "ws"} {
		t.Run(path, func(t *testing.T) {
			b := &backend{}
			s, _ := setup(t, b, nil, edge.Config{SendPath: path, Authenticate: func(*http.Request) (edge.Identity, error) { return edge.Identity{UID: "u", Scope: "s"}, nil }})
			ws, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(s.URL, "http")+"/ws", nil)
			if err != nil {
				t.Fatal(err)
			}
			defer ws.Close()
			err = ws.WriteJSON(edge.Request{Type: "append", RequestID: "send", Key: api.BusinessKey{Room: "r", UID: "u", Scope: "s", ClientMsgID: "m"}, OriginalBody: []byte("body")})
			if err != nil {
				t.Fatal(err)
			}
			_ = ws.SetReadDeadline(time.Now().Add(time.Second))
			var result edge.ResultMessage
			if err = ws.ReadJSON(&result); err != nil {
				t.Fatal(err)
			}
			want := api.CodeUnsupported
			if path == "ws" {
				want = api.CodeAccepted
			}
			if result.Code != want {
				t.Fatal(result)
			}
		})
	}
}
func TestGuestCannotAppendEvenWithScope(t *testing.T) {
	b := &backend{}
	s, _ := setup(t, b, nil, edge.Config{Authenticate: func(*http.Request) (edge.Identity, error) { return edge.Identity{UID: "0", Scope: "s"}, nil }})
	body, _ := json.Marshal(api.AppendRequest{Key: api.BusinessKey{Room: "r", UID: "0", Scope: "s", ClientMsgID: "m"}})
	resp, err := http.Post(s.URL+"/send", "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var result api.AcceptResult
	if err = json.NewDecoder(resp.Body).Decode(&result); err != nil {
		t.Fatal(err)
	}
	if result.Code != api.CodeScopeExpired {
		t.Fatal(result)
	}
}

type racingBackend struct {
	*backend
	started chan struct{}
	release chan struct{}
	once    sync.Once
}

func (b *racingBackend) ReadHead(ctx context.Context, room string) (api.ReadHead, error) {
	head, err := b.backend.ReadHead(ctx, room)
	wait := false
	b.once.Do(func() { wait = true; close(b.started) })
	if wait {
		select {
		case <-b.release:
		case <-ctx.Done():
			return api.ReadHead{}, ctx.Err()
		}
	}
	return head, err
}
func TestJoinRegistersBeforeFixedHeadRace(t *testing.T) {
	base := &backend{view: 1}
	b := &racingBackend{backend: base, started: make(chan struct{}), release: make(chan struct{})}
	live := fanout.NewMemoryLiveTransport(1<<20, 16)
	srv, err := edge.New(edge.Config{Target: fanout.Target{EdgeID: "e", EdgeBoot: "boot"}, PollInterval: 20 * time.Millisecond, BatchWindow: time.Millisecond, WriteTimeout: time.Second}, b, live)
	if err != nil {
		t.Fatal(err)
	}
	s := httptest.NewServer(srv)
	defer s.Close()
	defer srv.Close()
	type result struct {
		c   *client.Client
		err error
	}
	done := make(chan result, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	go func() {
		c, err := client.Dial(ctx, "ws"+strings.TrimPrefix(s.URL, "http")+"/ws", nil, api.Cursor{Room: "r"})
		done <- result{c, err}
	}()
	select {
	case <-b.started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	e := base.event(1)
	live.Publish(e, 1)
	close(b.release)
	got := <-done
	if got.err != nil {
		t.Fatal(got.err)
	}
	defer got.c.Close()
	next(t, got.c, 1)
}
