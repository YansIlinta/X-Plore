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
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/YansIlinta/X-Plore/api"
	"github.com/YansIlinta/X-Plore/client"
	"github.com/YansIlinta/X-Plore/edge"
	"github.com/YansIlinta/X-Plore/fanout"
	"github.com/YansIlinta/X-Plore/internal/lab"
	"github.com/YansIlinta/X-Plore/internal/testevent"
	"github.com/YansIlinta/X-Plore/room"
	"github.com/redis/go-redis/v9"
)

func TestR04ProcessHelper(t *testing.T) {
	raw := os.Getenv("XPLORE_R04_CONFIG")
	if raw == "" {
		return
	}
	var cfg lab.Config
	if err := json.Unmarshal([]byte(raw), &cfg); err != nil {
		t.Fatal(err)
	}
	if err := lab.Serve(context.Background(), os.Getenv("XPLORE_R04_ROLE"), cfg); err != nil {
		t.Fatal(err)
	}
}

type r04Process struct {
	role    string
	cmd     *exec.Cmd
	log     *os.File
	logPath string
	waited  bool
}

func launchR04(t *testing.T, role string, cfg lab.Config) *r04Process {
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
	cmd := exec.Command(exe, "-test.run=^TestR04ProcessHelper$", "-test.timeout=100s")
	runtimeRole := role
	if strings.HasPrefix(role, "roomd-") {
		runtimeRole = "roomd"
	} else if strings.HasPrefix(role, "edged-") {
		runtimeRole = "edged"
	}
	cmd.Env = append(os.Environ(), "XPLORE_R04_CONFIG="+string(data), "XPLORE_R04_ROLE="+runtimeRole)
	cmd.Stdout, cmd.Stderr = log, log
	if err = cmd.Start(); err != nil {
		log.Close()
		t.Fatal(err)
	}
	p := &r04Process{role: role, cmd: cmd, log: log, logPath: logPath}
	t.Cleanup(func() { p.stop(t) })
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		resp, getErr := (&http.Client{Timeout: 200 * time.Millisecond}).Get("http://" + cfg.Listen + "/health")
		if getErr == nil {
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return p
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	p.stop(t)
	t.Fatalf("%s did not become healthy; log=%s", role, p.readLog())
	return nil
}

func (p *r04Process) stop(t *testing.T) {
	t.Helper()
	if p.waited {
		return
	}
	killErr := p.cmd.Process.Kill()
	waitErr := p.cmd.Wait()
	p.waited = true
	closeErr := p.log.Close()
	if killErr != nil {
		t.Errorf("%s exited before requested stop: kill=%v wait=%v; log=%s", p.role, killErr, waitErr, p.readLog())
	} else {
		status, ok := p.cmd.ProcessState.Sys().(syscall.WaitStatus)
		if waitErr == nil || !ok || !status.Signaled() || status.Signal() != syscall.SIGKILL {
			t.Errorf("%s exited independently of requested SIGKILL: wait=%v state=%v; log=%s", p.role, waitErr, p.cmd.ProcessState, p.readLog())
		}
	}
	if closeErr != nil {
		t.Error(closeErr)
	}
	if t.Failed() {
		t.Logf("%s log: %s", p.role, p.readLog())
	}
}

func (p *r04Process) readLog() string {
	data, err := os.ReadFile(p.logPath)
	if err != nil {
		return err.Error()
	}
	return string(data)
}

func sendR04(t *testing.T, endpoint string, req api.AppendRequest) api.Event {
	t.Helper()
	data, err := json.Marshal(req)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+endpoint+"/send", bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(httpReq)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var result api.AcceptResult
	if err = json.NewDecoder(resp.Body).Decode(&result); err != nil {
		t.Fatal(err)
	}
	if result.Code != api.CodeAccepted || result.Event == nil {
		t.Fatalf("send %s: %+v", req.Key.ClientMsgID, result)
	}
	return *result.Event
}

// dropAcceptedResponse forwards a real HTTP request through the edge, waits for ACK_ACCEPTED,
// then closes the caller connection before writing any response bytes.
func dropAcceptedResponse(t *testing.T, target string, req api.AppendRequest) {
	t.Helper()
	done := make(chan error, 1)
	serveDone := make(chan error, 1)
	server := &http.Server{}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		data, readErr := io.ReadAll(r.Body)
		if readErr != nil {
			done <- readErr
			return
		}
		forward, requestErr := http.NewRequestWithContext(r.Context(), http.MethodPost, "http://"+target+"/send", bytes.NewReader(data))
		if requestErr != nil {
			done <- requestErr
			return
		}
		forward.Header.Set("Content-Type", "application/json")
		resp, postErr := (&http.Client{Timeout: 5 * time.Second}).Do(forward)
		if postErr != nil {
			done <- postErr
			return
		}
		defer resp.Body.Close()
		var result api.AcceptResult
		if decodeErr := json.NewDecoder(resp.Body).Decode(&result); decodeErr != nil {
			done <- decodeErr
			return
		}
		if result.Code != api.CodeAccepted || result.Event == nil {
			done <- fmt.Errorf("upstream result %+v", result)
			return
		}
		hijacker, ok := w.(http.Hijacker)
		if !ok {
			done <- fmt.Errorf("response writer cannot hijack")
			return
		}
		conn, _, hijackErr := hijacker.Hijack()
		if hijackErr == nil {
			hijackErr = conn.Close()
		}
		done <- hijackErr
	})
	go func() { serveDone <- server.Serve(ln) }()
	t.Cleanup(func() { server.Close() })
	data, err := json.Marshal(req)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+ln.Addr().String()+"/send", bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	resp, callErr := http.DefaultClient.Do(httpReq)
	if resp != nil {
		resp.Body.Close()
	}
	if callErr == nil {
		t.Fatal("dropped ACK request unexpectedly received an HTTP response")
	}
	select {
	case err = <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatalf("waiting for dropped upstream ACK: %v", ctx.Err())
	}
	if err = server.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case err = <-serveDone:
		if err != nil && err != http.ErrServerClosed {
			t.Fatalf("ACK drop proxy serve: %v", err)
		}
	case <-ctx.Done():
		t.Fatalf("waiting for ACK drop proxy shutdown: %v", ctx.Err())
	}
}

func replayR04(t *testing.T, backend *lab.Backend) []api.Event {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	result, err := backend.ReadRange(ctx, api.ReadRangeRequest{Room: "room", MaxBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	if !result.Complete {
		t.Fatalf("incomplete backend replay: %+v", result)
	}
	return result.Events
}

func waitR04Subscribers(t *testing.T, redisAddr, channel string, want int64) {
	t.Helper()
	client := redis.NewClient(&redis.Options{Addr: redisAddr, MaxRetries: -1, DialTimeout: time.Second, ReadTimeout: time.Second, WriteTimeout: time.Second, ContextTimeoutEnabled: true})
	defer client.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		counts, err := client.PubSubNumSub(ctx, channel).Result()
		if err == nil && counts[channel] == want {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("Redis subscribers channel=%s want=%d last=%d err=%v: %v", channel, want, counts[channel], err, ctx.Err())
		case <-ticker.C:
		}
	}
}

func TestR04RedisProcesses(t *testing.T) {
	redisAddr := os.Getenv("XPLORE_REDIS_ADDR")
	if redisAddr == "" {
		t.Skip("NOT_RUN: set XPLORE_REDIS_ADDR to an existing test Redis; Kafka/SQL archive is also NOT_RUN")
	}
	const seed int64 = 506
	requests := testevent.Requests(32, seed)
	environment := fmt.Sprintf("r04-%d", time.Now().UnixNano())
	fc := lab.FanoutConfig{Transport: "redis_pubsub", Redis: fanout.RedisOptions{Addr: redisAddr, Environment: environment, Subchannels: 1}}
	dir := t.TempDir()
	configs := make([]lab.Config, 3)
	members := make([]string, 3)
	peers, urls := make(map[string]string), make(map[string]string)
	for i := range configs {
		id := fmt.Sprint(i + 1)
		configs[i] = lab.Config{Fanout: fc, Listen: address(t), Room: lab.RoomConfig{ID: id, Group: "r04", RaftListen: address(t), WAL: filepath.Join(dir, id+".wal"), DB: filepath.Join(dir, id+".db")}}
		members[i] = "http://" + configs[i].Listen
		peers[id], urls[id] = configs[i].Room.RaftListen, members[i]
	}
	rooms := make(map[string]*r04Process)
	for i := range configs {
		configs[i].Room.Peers, configs[i].Room.Members = peers, urls
		rooms[members[i]] = launchR04(t, "roomd-"+fmt.Sprint(i+1), configs[i])
	}
	firstLeader := leader(t, members)
	backend := lab.NewBackend(members)
	mustCall(t, backend, "/scope", lab.Request{UID: "lab-user", Scope: "lab", Expires: 1000, RequestID: "r04-scope"})
	targets := []fanout.Target{{EdgeID: "edge-a", EdgeBoot: "boot-a", Lane: 0}, {EdgeID: "edge-b", EdgeBoot: "boot-b", Lane: 0}}
	planner := fanout.FixedPlanner{Workers: []fanout.Worker{{ID: "redis", Boot: "redis-r04"}}, Shards: 1}
	plan, err := planner.Plan(fanout.TargetSnapshot{MembershipRevision: 1, Targets: targets}, fanout.Heat{}, fanout.PreviousView{}, fanout.Budget{})
	if err != nil {
		t.Fatal(err)
	}
	initialView := mustCall(t, backend, "/install", lab.Request{Room: "room", Plan: plan}).View
	proxies := []*silentProxy{newSilentProxy(t, redisAddr), newSilentProxy(t, redisAddr)}
	edgeAddresses := []string{address(t), address(t)}
	edgeConfigs := make([]lab.Config, 2)
	edges := make([]*r04Process, 2)
	for i := range edges {
		edgeConfigs[i] = lab.Config{Fanout: fc, Counters: &lab.CounterConfig{Addr: redisAddr, Prefix: "xplore:" + environment}, Listen: edgeAddresses[i], Edge: lab.EdgeConfig{Edge: edge.Config{Target: targets[i], QueueBytes: 1 << 20, BatchWindow: 5 * time.Millisecond, PollInterval: 2 * time.Second, WriteTimeout: 3 * time.Second}, Members: members, UID: "lab-user", Scope: "lab"}}
		edgeConfigs[i].Fanout.Redis.Addr = proxies[i].ln.Addr().String()
		edges[i] = launchR04(t, "edged-"+fmt.Sprint(i+1), edgeConfigs[i])
	}
	apps := []*client.Client{dial(t, edgeAddresses[0], api.Cursor{Room: "room"}), dial(t, edgeAddresses[1], api.Cursor{Room: "room"})}
	redisChannel := fanout.RedisChannel(environment, "room", "0")
	waitR04Subscribers(t, redisAddr, redisChannel, 2)
	displayed := make([][]api.Event, 2)
	accepted := make([]api.Event, 0, len(requests))
	liveDisplayed, replayDisplayed := 0, 0
	var initialLive [2]int
	appendNext := func(app int, timeout time.Duration) {
		event := next(t, apps[app], timeout)
		displayed[app] = append(displayed[app], event)
		switch apps[app].LastMode {
		case "LIVE":
			liveDisplayed++
		case "REPLAY":
			replayDisplayed++
		default:
			t.Fatalf("app%d unexpected mode=%s", app, apps[app].LastMode)
		}
	}

	for i := 0; i < 8; i++ {
		if i == 3 {
			dropAcceptedResponse(t, edgeAddresses[0], requests[i])
			accepted = append(accepted, sendR04(t, edgeAddresses[1], requests[i]))
		} else {
			accepted = append(accepted, sendR04(t, edgeAddresses[i%2], requests[i]))
		}
		for n := range apps {
			appendNext(n, 3*time.Second)
			if apps[n].LastMode == "LIVE" {
				initialLive[n]++
			}
		}
	}
	for n, count := range initialLive {
		if count == 0 {
			t.Fatalf("initial app%d received no LIVE events", n)
		}
	}
	if err = testevent.CheckRequests(requests[:8], accepted); err != nil {
		t.Fatal(err)
	}
	t.Logf("stage=ack_drop seed=%d ops=8 accepted=8 retries=1 displayed=%d live=%d replay=%d app0_live=%d app1_live=%d roles=3_roomd+2_edged fault=successful_HTTP_ACK_response_dropped config=redis_pubsub+raft_only", seed, len(displayed[0])+len(displayed[1]), liveDisplayed, replayDisplayed, initialLive[0], initialLive[1])

	rooms[firstLeader].stop(t)
	remaining := make([]string, 0, 2)
	for _, member := range members {
		if member != firstLeader {
			remaining = append(remaining, member)
		}
	}
	secondLeader := leader(t, remaining)
	rooms[firstLeader] = launchR04(t, "roomd-restarted", configs[indexOfR04(members, firstLeader)])
	secondBackend := lab.NewBackend([]string{secondLeader})
	for range room.LeaseTicks {
		clock := mustCall(t, secondBackend, "/clock", lab.Request{}).Clock
		mustCall(t, secondBackend, "/tick", lab.Request{Expected: clock.Tick})
	}
	retry := sendR04(t, edgeAddresses[1], requests[3])
	if err = testevent.Check([]api.Event{accepted[3]}, []api.Event{retry}); err != nil {
		t.Fatalf("same ID after leader restart: %v", err)
	}
	for i := 8; i < 16; i++ {
		accepted = append(accepted, sendR04(t, edgeAddresses[i%2], requests[i]))
		for n := range apps {
			appendNext(n, 3*time.Second)
		}
	}
	t.Logf("stage=leader_restart seed=%d ops=16 accepted=16 retries=2 displayed=%d live=%d replay=%d roles=3_roomd+2_edged fault=leader_kill_restart_same_wal_fsm config=redis_pubsub+raft_only", seed, len(displayed[0])+len(displayed[1]), liveDisplayed, replayDisplayed)

	edgeCursor := apps[0].Cursor()
	apps[0].Close()
	edges[0].stop(t)
	for i := 16; i < 20; i++ {
		accepted = append(accepted, sendR04(t, edgeAddresses[1], requests[i]))
		appendNext(1, 3*time.Second)
	}
	targets[0].EdgeBoot = "boot-a-restarted"
	plan, err = planner.Plan(fanout.TargetSnapshot{MembershipRevision: 2, Targets: targets}, fanout.Heat{}, initialView, fanout.Budget{})
	if err != nil {
		t.Fatal(err)
	}
	mustCall(t, backend, "/install", lab.Request{Room: "room", Expected: initialView.ViewEpoch, Plan: plan})
	edgeConfigs[0].Edge.Edge.Target = targets[0]
	edges[0] = launchR04(t, "edged-1-restarted", edgeConfigs[0])
	apps[0] = dial(t, edgeAddresses[0], edgeCursor)
	for range 4 {
		appendNext(0, 3*time.Second)
		if apps[0].LastMode != "REPLAY" {
			t.Fatalf("restarted edge backlog mode=%s, want REPLAY", apps[0].LastMode)
		}
	}
	leaseBackend := lab.NewBackend(members)
	for range room.LeaseTicks {
		clock := mustCall(t, leaseBackend, "/clock", lab.Request{}).Clock
		mustCall(t, leaseBackend, "/tick", lab.Request{Expected: clock.Tick})
	}
	t.Logf("stage=edge_restart seed=%d ops=20 accepted=20 retries=2 displayed=%d live=%d replay=%d roles=3_roomd+2_edged fault=edge_kill_restart_application_cursor_preserved config=redis_pubsub+raft_only", seed, len(displayed[0])+len(displayed[1]), liveDisplayed, replayDisplayed)

	waitR04Subscribers(t, redisAddr, redisChannel, 2)
	proxies[0].silent.Store(true)
	for i := 20; i < 28; i++ {
		accepted = append(accepted, sendR04(t, edgeAddresses[1], requests[i]))
		appendNext(1, 3*time.Second)
	}
	for range 8 {
		appendNext(0, 6*time.Second)
		if apps[0].LastMode != "REPLAY" {
			t.Fatalf("silent live recovered as %s, want REPLAY", apps[0].LastMode)
		}
	}
	t.Logf("stage=silent_tail_recovery seed=%d ops=28 accepted=28 retries=2 displayed=%d live=%d replay=%d roles=3_roomd+2_edged fault=redis_live_missing_silent_tail config=redis_pubsub+raft_only", seed, len(displayed[0])+len(displayed[1]), liveDisplayed, replayDisplayed)
	proxies[0].silent.Store(false)
	var recoveryFirstModes [2]string
	var restoredLive [2]int
	for i := 28; i < len(requests); i++ {
		accepted = append(accepted, sendR04(t, edgeAddresses[i%2], requests[i]))
		for n := range apps {
			appendNext(n, 3*time.Second)
			if i == 28 {
				recoveryFirstModes[n] = apps[n].LastMode
			} else if apps[n].LastMode == "LIVE" {
				restoredLive[n]++
			}
		}
		if i == 28 {
			// 静默期遗留的旧流游标存在 gap 时，首条会先 Replay 并在下一次 poll 建立新订阅。
			waitR04Subscribers(t, redisAddr, redisChannel, 2)
			t.Logf("stage=redis_restore_first index=%d id=%s app0_mode=%s app1_mode=%s", i, requests[i].Key.ClientMsgID, recoveryFirstModes[0], recoveryFirstModes[1])
		}
	}
	for n, count := range restoredLive {
		if count == 0 {
			t.Fatalf("restored events 29..31 app%d received no LIVE events", n)
		}
	}
	t.Logf("stage=redis_restored_live app0_live=%d app1_live=%d window=29..31", restoredLive[0], restoredLive[1])
	if err = testevent.CheckRequests(requests, accepted); err != nil {
		t.Fatal(err)
	}
	for i := range displayed {
		if err = testevent.Check(accepted, displayed[i]); err != nil {
			t.Fatalf("app%d display: %v", i, err)
		}
	}
	replayed := replayR04(t, backend)
	if err = testevent.Check(accepted, replayed); err != nil {
		t.Fatalf("Raft-only backend replay: %v", err)
	}
	canonical, err := json.Marshal(accepted)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("canonical_ack_json=%s", canonical)
	t.Logf("seed=%d unique_requests=%d http_attempts=34 accepted=%d retries=2 displayed=%d live=%d replay=%d backend_replay=%d roles=3_roomd+2_edged faults=ack_response_drop,leader_kill_restart_same_wal_fsm,edge_kill_restart_cursor_backlog,redis_live_silent_tail config=redis_pubsub+raft_only archive=NOT_RUN(Kafka/SQL)", seed, len(requests), len(accepted), len(displayed[0])+len(displayed[1]), liveDisplayed, replayDisplayed, len(replayed))
}

func indexOfR04(values []string, want string) int {
	for i, value := range values {
		if value == want {
			return i
		}
	}
	panic("member not found")
}
