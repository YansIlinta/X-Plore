package process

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
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/YansIlinta/X-Plore/api"
	"github.com/YansIlinta/X-Plore/client"
	"github.com/YansIlinta/X-Plore/edge"
	"github.com/YansIlinta/X-Plore/fanout"
	"github.com/YansIlinta/X-Plore/internal/lab"
	"github.com/YansIlinta/X-Plore/internal/raft"
	"github.com/YansIlinta/X-Plore/room"
)

func TestR02ProcessHelper(t *testing.T) {
	raw := os.Getenv("XPLORE_R02_CONFIG")
	if raw == "" {
		return
	}
	var cfg lab.Config
	if err := json.Unmarshal([]byte(raw), &cfg); err != nil {
		t.Fatal(err)
	}
	if err := lab.Serve(context.Background(), os.Getenv("XPLORE_R02_ROLE"), cfg); err != nil {
		t.Fatal(err)
	}
}
func address(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	a := ln.Addr().String()
	if err = ln.Close(); err != nil {
		t.Fatal(err)
	}
	return a
}
func launch(t *testing.T, role string, cfg lab.Config) *exec.Cmd {
	t.Helper()
	data, err := json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	logPath := filepath.Join(t.TempDir(), role+".log")
	log, err := os.Create(logPath)
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(exe, "-test.run=^TestR02ProcessHelper$", "-test.timeout=100s")
	cmd.Env = append(os.Environ(), "XPLORE_R02_CONFIG="+string(data), "XPLORE_R02_ROLE="+role)
	cmd.Stdout = log
	cmd.Stderr = log
	if err = cmd.Start(); err != nil {
		log.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := cmd.Process.Kill(); err != nil {
			t.Logf("kill %s: %v", role, err)
		}
		err := cmd.Wait()
		if err == nil {
			t.Errorf("%s unexpectedly exited successfully", role)
		}
		if err = log.Close(); err != nil {
			t.Error(err)
		}
		if t.Failed() {
			data, readErr := os.ReadFile(logPath)
			t.Logf("%s log read=%v: %s", role, readErr, data)
		}
	})
	httpClient := &http.Client{Timeout: 200 * time.Millisecond}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		resp, err := httpClient.Get("http://" + cfg.Listen + "/health")
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return cmd
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("%s did not become healthy", role)
	return nil
}
func mustCall(t *testing.T, b *lab.Backend, path string, req lab.Request) lab.Reply {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	reply, err := b.Call(ctx, path, req)
	if err != nil {
		t.Fatalf("%s: %v", path, err)
	}
	return reply
}
func leader(t *testing.T, members []string) string {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		for _, member := range members {
			ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
			reply, err := lab.Call(ctx, &http.Client{Timeout: 300 * time.Millisecond}, member, "/status", lab.Request{})
			cancel()
			if err == nil && reply.Status.Role == raft.Leader {
				return member
			}
		}
		time.Sleep(30 * time.Millisecond)
	}
	t.Fatal("no Raft leader")
	return ""
}
func dial(t *testing.T, endpoint string, cursor api.Cursor) *client.Client {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	c, err := client.Dial(ctx, "ws://"+endpoint+"/ws", nil, cursor)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}
func next(t *testing.T, c *client.Client, timeout time.Duration) api.Event {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	event, err := c.Next(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return event
}
func send(t *testing.T, endpoint string, id int) api.Event {
	t.Helper()
	req := api.AppendRequest{Key: api.BusinessKey{Room: "room", UID: "lab-user", Scope: "lab", ClientMsgID: fmt.Sprintf("m-%d", id)}, OriginalBody: []byte(fmt.Sprintf("message-%d", id))}
	body, err := json.Marshal(req)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	r, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+endpoint+"/send", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	r.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(r)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var result api.AcceptResult
	if err = json.NewDecoder(resp.Body).Decode(&result); err != nil {
		t.Fatal(err)
	}
	if result.Code != api.CodeAccepted || result.Event == nil {
		t.Fatalf("send %d: %+v", id, result)
	}
	return *result.Event
}

// 代理只吞掉服务端后续字节，保留 TCP；没有 EOF 触发的重连，静默尾只能靠 head 检测。
type silentProxy struct {
	ln     net.Listener
	target string
	silent atomic.Bool
	mu     sync.Mutex
	conns  map[net.Conn]struct{}
}

func newSilentProxy(t *testing.T, target string) *silentProxy {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &silentProxy{ln: ln, target: target, conns: make(map[net.Conn]struct{})}
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go p.forward(conn)
		}
	}()
	t.Cleanup(func() {
		ln.Close()
		p.mu.Lock()
		defer p.mu.Unlock()
		for c := range p.conns {
			c.Close()
		}
	})
	return p
}
func (p *silentProxy) forward(in net.Conn) {
	defer in.Close()
	out, err := net.DialTimeout("tcp", p.target, time.Second)
	if err != nil {
		return
	}
	defer out.Close()
	p.mu.Lock()
	p.conns[in] = struct{}{}
	p.conns[out] = struct{}{}
	p.mu.Unlock()
	defer func() { p.mu.Lock(); delete(p.conns, in); delete(p.conns, out); p.mu.Unlock() }()
	done := make(chan struct{})
	go func() { io.Copy(out, in); out.Close(); close(done) }()
	buf := make([]byte, 32<<10)
	for {
		n, err := out.Read(buf)
		if n > 0 && !p.silent.Load() {
			if _, writeErr := in.Write(buf[:n]); writeErr != nil {
				break
			}
		}
		if err != nil {
			break
		}
	}
	in.Close()
	<-done
}

func TestR02CommittedEdgeProcesses(t *testing.T) {
	for _, transport := range []string{"direct", "redis_pubsub"} {
		t.Run(transport, func(t *testing.T) {
			redisAddr := os.Getenv("XPLORE_REDIS_ADDR")
			if transport == "redis_pubsub" && redisAddr == "" {
				t.Skip("set XPLORE_REDIS_ADDR for real Redis process integration")
			}
			runCommittedEdgeProcesses(t, transport, redisAddr)
		})
	}
}

func runCommittedEdgeProcesses(t *testing.T, transport, redisAddr string) {
	const seed = 503
	fc := lab.FanoutConfig{Transport: transport, Redis: fanout.RedisOptions{Addr: redisAddr, Environment: fmt.Sprintf("process-%d", time.Now().UnixNano()), Subchannels: 1}}
	dir := t.TempDir()
	configs := make([]lab.Config, 3)
	members := make([]string, 3)
	peers := make(map[string]string)
	urls := make(map[string]string)
	for i := range configs {
		id := fmt.Sprint(i + 1)
		configs[i] = lab.Config{Fanout: fc, Listen: address(t), Room: lab.RoomConfig{ID: id, Group: "r02", RaftListen: address(t), WAL: filepath.Join(dir, id+".wal"), DB: filepath.Join(dir, id+".db")}}
		members[i] = "http://" + configs[i].Listen
		peers[id] = configs[i].Room.RaftListen
		urls[id] = members[i]
	}
	roomProcesses := make(map[string]*exec.Cmd)
	for i := range configs {
		configs[i].Room.Peers = peers
		configs[i].Room.Members = urls
		roomProcesses[members[i]] = launch(t, "roomd", configs[i])
	}
	leaderURL := leader(t, members)
	backend := lab.NewBackend(members)
	mustCall(t, backend, "/scope", lab.Request{UID: "lab-user", Scope: "lab", Expires: 1000, RequestID: "scope"})
	targets := []fanout.Target{{EdgeID: "edge-a", EdgeBoot: "boot-a", Lane: 0}, {EdgeID: "edge-b", EdgeBoot: "boot-b", Lane: 0}}
	planner := fanout.FixedPlanner{Workers: []fanout.Worker{{ID: "direct", Boot: "direct-boot"}}, Shards: 1}
	plan, err := planner.Plan(fanout.TargetSnapshot{MembershipRevision: 1, Targets: targets}, fanout.Heat{}, fanout.PreviousView{}, fanout.Budget{})
	if err != nil {
		t.Fatal(err)
	}
	first := mustCall(t, backend, "/install", lab.Request{Room: "room", Plan: plan}).View
	liveAddress := strings.TrimPrefix(leaderURL, "http://")
	if transport == "redis_pubsub" {
		liveAddress = redisAddr
	}
	proxies := []*silentProxy{newSilentProxy(t, liveAddress), newSilentProxy(t, liveAddress)}
	edges := []string{address(t), address(t)}
	for i, target := range targets {
		// 故意先选 follower，证明显式 NOT_LEADER 提示路由仍保持原业务 key。
		route := append([]string(nil), members...)
		for j, member := range route {
			if member != leaderURL {
				route[0], route[j] = route[j], route[0]
				break
			}
		}
		cfg := lab.Config{Fanout: fc, Listen: edges[i], Edge: lab.EdgeConfig{Edge: edge.Config{Target: target, QueueBytes: 1 << 20, BatchWindow: 5 * time.Millisecond, PollInterval: 10 * time.Second, WriteTimeout: 3 * time.Second}, Members: route, Live: "http://" + proxies[i].ln.Addr().String() + "/tail", UID: "lab-user", Scope: "lab"}}
		if transport == "redis_pubsub" {
			cfg.Fanout.Redis.Addr = proxies[i].ln.Addr().String()
			cfg.Counters = &lab.CounterConfig{Addr: redisAddr, Prefix: "xplore:" + fc.Redis.Environment}
		}
		launch(t, "edged", cfg)
	}
	clients := []*client.Client{dial(t, edges[0], api.Cursor{Room: "room"}), nil, nil}
	// 先等两个房间流建立再开始计时；本阶段短于 10s head poll，不能靠轮询掩盖 live 断路。
	accepted := make([]api.Event, 0, 12)
	delivered := []int{0, 0, 0}
	previous := []uint64{0, 0, 0}
	duplicates, ordering := 0, 0
	check := func(i int, event api.Event) {
		t.Helper()
		if event.PrevSeq != previous[i] {
			ordering++
		}
		if event.Seq <= previous[i] {
			duplicates++
		}
		if delivered[i] >= len(accepted) || !reflect.DeepEqual(event, accepted[delivered[i]]) {
			t.Fatalf("client%d altered/out-of-order event: %+v", i, event)
		}
		previous[i] = event.Seq
		delivered[i]++
	}
	// join 的第一次回放固定到 B；后续新消息进入直接长流。
	start := time.Now()
	for n := 1; n <= 10; n++ {
		accepted = append(accepted, send(t, edges[n%2], n))
		check(0, next(t, clients[0], 2*time.Second))
		if n > 1 && clients[0].LastMode != "LIVE" {
			t.Fatalf("initial event %d mode %s, expected LIVE", n, clients[0].LastMode)
		}
		if n == 4 {
			clients[1] = dial(t, edges[1], api.Cursor{Room: "room"})
			// 第三个应用暂停消费，其他连接仍逐条及时接收；之后完整补验其积压。
			clients[2] = dial(t, edges[0], api.Cursor{Room: "room"})
			for k := 0; k < 4; k++ {
				check(1, next(t, clients[1], 2*time.Second))
			}
		} else if n > 4 {
			check(1, next(t, clients[1], 2*time.Second))
		}
	}
	for range 10 {
		check(2, next(t, clients[2], 2*time.Second))
	}
	if elapsed := time.Since(start); elapsed >= 8*time.Second {
		t.Fatalf("initial live stage elapsed %s reaches polling window", elapsed)
	}
	status := mustCall(t, lab.NewBackend([]string{leaderURL}), "/status", lab.Request{})
	if transport == "direct" && status.HTTP2TailOpens < 2 {
		t.Fatalf("no real HTTP2 source streams: %d", status.HTTP2TailOpens)
	}
	duplicate := send(t, edges[1], 10)
	if !reflect.DeepEqual(duplicate, accepted[9]) {
		t.Fatal("same key retry changed result")
	}
	cursor := clients[1].Cursor()
	if cursor.Seq != 10 {
		t.Fatal("incomplete displayed cursor", cursor)
	}
	clients[1].Close()
	plan, err = planner.Plan(fanout.TargetSnapshot{MembershipRevision: 2, Targets: targets}, fanout.Heat{}, first, fanout.Budget{})
	if err != nil {
		t.Fatal(err)
	}
	second := mustCall(t, backend, "/install", lab.Request{Room: "room", Expected: first.ViewEpoch, Plan: plan}).View
	if second.BoundarySeq != 10 {
		t.Fatalf("view boundary %d, want 10", second.BoundarySeq)
	}
	clock := mustCall(t, backend, "/clock", lab.Request{}).Clock
	for n := uint64(0); n < room.LeaseTicks; n++ {
		mustCall(t, backend, "/tick", lab.Request{Expected: clock.Tick + n})
	}
	accepted = append(accepted, send(t, edges[0], 11))
	if accepted[10].Seq != 1001 || accepted[10].PrevSeq != 10 {
		t.Fatalf("takeover jump: %+v", accepted[10])
	}
	check(0, next(t, clients[0], 12*time.Second))
	check(2, next(t, clients[2], 3*time.Second))
	clients[1] = dial(t, edges[1], cursor)
	check(1, next(t, clients[1], 3*time.Second))
	for _, proxy := range proxies {
		proxy.silent.Store(true)
	}
	accepted = append(accepted, send(t, edges[1], 12))
	for i, c := range clients {
		check(i, next(t, c, 13*time.Second))
	}
	// 杀旧源后，只读状态发现新 leader；旧 owner 租约先自然/逻辑到期，新实例不能冒用。
	if err := roomProcesses[leaderURL].Process.Kill(); err != nil {
		t.Fatal(err)
	}
	remaining := make([]string, 0, 2)
	for _, member := range members {
		if member != leaderURL {
			remaining = append(remaining, member)
		}
	}
	newLeader := leader(t, remaining)
	newBackend := lab.NewBackend([]string{newLeader})
	for n := uint64(0); n < room.LeaseTicks; n++ {
		clock := mustCall(t, newBackend, "/clock", lab.Request{}).Clock
		mustCall(t, newBackend, "/tick", lab.Request{Expected: clock.Tick})
	}
	// Edge 后台读头失败会刷新成员提示，下一次同业务 key HTTP 请求可重新路由。
	deadline := time.Now().Add(14 * time.Second)
	for time.Now().Before(deadline) {
		head, err := backend.ReadHead(context.Background(), "room")
		if err == nil && head.Accepted == 1002 {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	// 首次到旧 leader 的网络错误必须是 UNKNOWN；测试作为客户端显式重试原 key。
	accepted = append(accepted, sendAfterUnknown(t, edges[0], 13))
	if accepted[12].Seq != 2001 || accepted[12].PrevSeq != 1002 {
		t.Fatalf("new owner jump: %+v", accepted[12])
	}
	for i, c := range clients {
		check(i, next(t, c, 15*time.Second))
	}
	newStatus := mustCall(t, newBackend, "/status", lab.Request{})
	if transport == "direct" && newStatus.HTTP2TailOpens < 1 {
		t.Fatal("new source did not receive HTTP2 tail subscription")
	}
	for i, count := range delivered {
		if count != len(accepted) {
			t.Fatalf("edge%d delivered %d of %d", i, count, len(accepted))
		}
	}
	if ordering != 0 || duplicates != 0 {
		t.Fatalf("ordering=%d duplicates=%d", ordering, duplicates)
	}
	t.Logf("transport=%s seed=%d operations=14 accepted=%d delivered=%d targets=2 clients=3 delayed_consumer=10 ordering_violations=%d duplicate_violations=%d http2_tail_opens=%d live_initial=10 manual_boundary=10 takeover_seq=1001 silent_tail=1002", transport, seed, len(accepted), delivered[0]+delivered[1]+delivered[2], ordering, duplicates, status.HTTP2TailOpens)
}

func sendAfterUnknown(t *testing.T, endpoint string, id int) api.Event {
	t.Helper()
	req := api.AppendRequest{Key: api.BusinessKey{Room: "room", UID: "lab-user", Scope: "lab", ClientMsgID: fmt.Sprintf("m-%d", id)}, OriginalBody: []byte(fmt.Sprintf("message-%d", id))}
	data, err := json.Marshal(req)
	if err != nil {
		t.Fatal(err)
	}
	client := &http.Client{Timeout: 4 * time.Second}
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		resp, err := client.Post("http://"+endpoint+"/send", "application/json", bytes.NewReader(data))
		if err != nil {
			t.Fatal(err)
		}
		var result api.AcceptResult
		err = json.NewDecoder(resp.Body).Decode(&result)
		resp.Body.Close()
		if err != nil {
			t.Fatal(err)
		}
		if result.Code == api.CodeAccepted && result.Event != nil {
			return *result.Event
		}
		if result.Code != api.CodeUnknown && result.Code != api.CodeNotOwner && result.Code != api.CodeUnavailable {
			t.Fatalf("unexpected retry code: %+v", result)
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatal("same-key retry did not resolve after source failover")
	return api.Event{}
}
