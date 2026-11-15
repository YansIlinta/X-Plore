package edge_test

import (
	"context"
	"fmt"
	"io"
	"net"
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
	"github.com/redis/go-redis/v9"
)

// 故障配置只作用于本测试创建的无持久化 Redis，不修改外部实例。
type isolatedRedis struct {
	t       *testing.T
	address string
	binary  string
	dir     string
	logPath string
	cmd     *exec.Cmd
	log     *os.File
	admin   *redis.Client
}

func newIsolatedRedis(t *testing.T) *isolatedRedis {
	t.Helper()
	binary := os.Getenv("XPLORE_REDIS_SERVER")
	if binary == "" {
		var err error
		binary, err = exec.LookPath("redis-server")
		if err != nil {
			t.Skip("redis-server unavailable; set XPLORE_REDIS_SERVER for real Redis fault integration")
		}
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	if err = ln.Close(); err != nil {
		t.Fatal(err)
	}
	r := &isolatedRedis{t: t, address: addr, binary: binary, dir: t.TempDir()}
	r.logPath = filepath.Join(r.dir, "redis.log")
	r.admin = redis.NewClient(&redis.Options{Addr: addr, DialTimeout: time.Second, ReadTimeout: time.Second, WriteTimeout: time.Second, MaxRetries: -1})
	t.Cleanup(func() {
		r.stop()
		if err := r.admin.Close(); err != nil {
			t.Error(err)
		}
		if t.Failed() {
			data, err := os.ReadFile(r.logPath)
			t.Logf("isolated Redis log err=%v:\n%s", err, data)
		}
	})
	r.start()
	return r
}

func (r *isolatedRedis) start() {
	r.t.Helper()
	_, port, err := net.SplitHostPort(r.address)
	if err != nil {
		r.t.Fatal(err)
	}
	r.log, err = os.OpenFile(r.logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0600)
	if err != nil {
		r.t.Fatal(err)
	}
	r.cmd = exec.Command(r.binary, "--bind", "127.0.0.1", "--port", port, "--dir", r.dir, "--maxmemory", "128mb", "--save", "", "--appendonly", "no", "--loglevel", "notice")
	r.cmd.Stdout, r.cmd.Stderr = r.log, r.log
	if err = r.cmd.Start(); err != nil {
		r.t.Fatal(err)
	}
	waitRedis(r.t, "Redis ready", func() bool { return r.admin.Ping(context.Background()).Err() == nil })
}

func (r *isolatedRedis) stop() {
	r.t.Helper()
	if r.cmd == nil {
		return
	}
	if err := r.cmd.Process.Signal(os.Interrupt); err != nil {
		r.t.Error(err)
	}
	if err := r.cmd.Wait(); err != nil {
		r.t.Error(err)
	}
	if err := r.log.Close(); err != nil {
		r.t.Error(err)
	}
	r.cmd = nil
}

func waitRedis(t *testing.T, description string, ready func() bool) {
	t.Helper()
	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		if ready() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("timeout waiting for " + description)
}

func redisLive(t *testing.T, addr, environment string) *fanout.RedisTransport {
	t.Helper()
	live, err := fanout.NewRedisTransport(fanout.RedisOptions{Addr: addr, Environment: environment, Subchannels: 1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := live.Close(); err != nil {
			t.Error(err)
		}
	})
	return live
}

func pubsubID(t *testing.T, r *isolatedRedis) string {
	t.Helper()
	text, err := r.admin.ClientList(context.Background()).Result()
	if err != nil {
		t.Fatal(err)
	}
	for _, line := range strings.Split(text, "\n") {
		if strings.Contains(line, "cmd=subscribe") {
			return strings.Fields(line)[0]
		}
	}
	return ""
}

func awaitSubscription(t *testing.T, r *isolatedRedis, live *fanout.RedisTransport, want int64) {
	t.Helper()
	channel := live.Channel("r", fanout.Target{EdgeID: "e", EdgeBoot: "boot"})
	waitRedis(t, fmt.Sprintf("subscriber count=%d", want), func() bool {
		counts, err := r.admin.PubSubNumSub(context.Background(), channel).Result()
		return err == nil && counts[channel] == want
	})
}

func publishRedis(t *testing.T, live *fanout.RedisTransport, event api.Event) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := live.Publish(ctx, event); err != nil {
		t.Fatal(err)
	}
}

func nextExact(t *testing.T, c *client.Client, want api.Event) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	got, err := c.Next(ctx)
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("event mismatch got=%+v want=%+v err=%v", got, want, err)
	}
}

func TestRedisGatewayRestartReplayAndLastViewerUnsubscribe(t *testing.T) {
	r := newIsolatedRedis(t)
	live := redisLive(t, r.address, "restart")
	b := &backend{view: 1}
	s, _ := setup(t, b, live, edge.Config{PollInterval: 200 * time.Millisecond})
	first := dial(t, s, api.Cursor{Room: "r"})
	second := dial(t, s, api.Cursor{Room: "r"})
	awaitSubscription(t, r, live, 1)
	e := b.event(1)
	publishRedis(t, live, e)
	nextExact(t, first, e)
	nextExact(t, second, e)
	if first.LastMode != "LIVE" || second.LastMode != "LIVE" {
		t.Fatal("initial event was not delivered live")
	}
	r.stop()
	e = b.event(2)
	nextExact(t, first, e)
	nextExact(t, second, e)
	if first.LastMode != "REPLAY" || second.LastMode != "REPLAY" {
		t.Fatal("Redis outage did not recover through Replay")
	}
	r.start()
	awaitSubscription(t, r, live, 1)
	e = b.event(3)
	publishRedis(t, live, e)
	nextExact(t, first, e)
	nextExact(t, second, e)
	if first.LastMode != "LIVE" || second.LastMode != "LIVE" {
		t.Fatal("Redis restart did not restore live delivery")
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	awaitSubscription(t, r, live, 1)
	if err := second.Close(); err != nil {
		t.Fatal(err)
	}
	awaitSubscription(t, r, live, 0)
	t.Log("real_redis_restart=1 replay_events=2 delivered=6 ordering_violations=0 duplicate_violations=0 shared_room_subscriptions=1 last_viewer_subscriptions=0; history backend=in-memory fixture")
}

// 暂停从 Redis 读取，制造真实 TCP 背压；不丢字节，也不主动断开订阅。
type pausedRedisProxy struct {
	ln     net.Listener
	target string
	paused atomic.Bool
	closed chan struct{}
	mu     sync.Mutex
	conns  map[net.Conn]struct{}
}

func newPausedRedisProxy(t *testing.T, target string) *pausedRedisProxy {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &pausedRedisProxy{ln: ln, target: target, closed: make(chan struct{}), conns: make(map[net.Conn]struct{})}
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
		close(p.closed)
		ln.Close()
		p.mu.Lock()
		defer p.mu.Unlock()
		for c := range p.conns {
			c.Close()
		}
	})
	return p
}

func (p *pausedRedisProxy) forward(in net.Conn) {
	defer in.Close()
	out, err := net.DialTimeout("tcp", p.target, time.Second)
	if err != nil {
		return
	}
	defer out.Close()
	if err = out.(*net.TCPConn).SetReadBuffer(64 << 10); err != nil {
		return
	}
	p.mu.Lock()
	p.conns[in], p.conns[out] = struct{}{}, struct{}{}
	p.mu.Unlock()
	defer func() { p.mu.Lock(); delete(p.conns, in); delete(p.conns, out); p.mu.Unlock() }()
	go func() { _, _ = io.Copy(out, in); out.Close() }()
	buf := make([]byte, 32<<10)
	wasPaused := false
	for {
		for p.paused.Load() {
			wasPaused = true
			select {
			case <-p.closed:
				return
			case <-time.After(5 * time.Millisecond):
			}
		}
		if wasPaused {
			if err := out.(*net.TCPConn).SetReadBuffer(1 << 20); err != nil {
				return
			}
			wasPaused = false
		}
		n, err := out.Read(buf)
		if n > 0 {
			if _, writeErr := in.Write(buf[:n]); writeErr != nil {
				return
			}
		}
		if err != nil {
			return
		}
	}
}

func TestRedisGatewayOutputBufferDisconnectReplay(t *testing.T) {
	r := newIsolatedRedis(t)
	proxy := newPausedRedisProxy(t, r.address)
	live := redisLive(t, proxy.ln.Addr().String(), "output-buffer")
	publisher := redisLive(t, r.address, "output-buffer")
	b := &backend{view: 1}
	s, _ := setup(t, b, live, edge.Config{QueueBytes: 4 << 20, PollInterval: 200 * time.Millisecond})
	c := dial(t, s, api.Cursor{Room: "r"})
	awaitSubscription(t, r, publisher, 1)
	oldID := pubsubID(t, r)
	if oldID == "" {
		t.Fatal("no Redis subscriber client")
	}
	e := b.event(1)
	publishRedis(t, publisher, e)
	nextExact(t, c, e)
	if c.LastMode != "LIVE" {
		t.Fatal("initial event was not live")
	}
	if err := r.admin.ConfigSet(context.Background(), "client-output-buffer-limit", "pubsub 65536 0 0").Err(); err != nil {
		t.Fatal(err)
	}
	proxy.paused.Store(true)
	accepted := make([]api.Event, 0, 512)
	var evidence string
	for i := uint64(2); i <= 1025; i++ {
		b.mu.Lock()
		e = api.Event{Room: "r", Seq: i, PrevSeq: i - 1, GroupID: "g", AcceptedIndex: i, OwnerEpoch: 1, AcceptViewEpoch: 1, Key: api.BusinessKey{Room: "r", UID: "u", Scope: "s", ClientMsgID: fmt.Sprint(i)}, OriginalHash: "YQ==", PayloadHash: "Yg==", Body: []byte(strings.Repeat("x", 8192))}
		b.events = append(b.events, e)
		b.mu.Unlock()
		accepted = append(accepted, e)
		publishRedis(t, publisher, e)
		data, err := os.ReadFile(r.logPath)
		if err != nil {
			t.Fatal(err)
		}
		for _, line := range strings.Split(string(data), "\n") {
			if strings.Contains(line, "output buffer limits") && strings.Contains(line, oldID+" ") {
				evidence = line
			}
		}
		if evidence != "" {
			break
		}
	}
	if evidence == "" {
		t.Fatal("Redis never logged an output-buffer-limit disconnection")
	}
	if err := r.admin.ConfigSet(context.Background(), "client-output-buffer-limit", "pubsub 33554432 8388608 60").Err(); err != nil {
		t.Fatal(err)
	}
	// 在断线后再产生一个未发布的尾帧，保证必须有 Replay 恢复证据。
	accepted = append(accepted, b.event(uint64(len(accepted)+2)))
	proxy.paused.Store(false)
	replayed := 0
	for _, want := range accepted {
		nextExact(t, c, want)
		if c.LastMode == "REPLAY" {
			replayed++
		}
	}
	if replayed == 0 {
		t.Fatal("no event recovered by Replay")
	}
	waitRedis(t, "new Redis subscriber client", func() bool {
		id := pubsubID(t, r)
		return id != "" && id != oldID
	})
	newID := pubsubID(t, r)
	e = b.event(uint64(len(accepted) + 2))
	publishRedis(t, publisher, e)
	nextExact(t, c, e)
	if c.LastMode != "LIVE" {
		t.Fatal("resubscription did not restore LIVE delivery")
	}
	t.Logf("redis_output_buffer_evidence=%s", evidence)
	t.Logf("server_disconnect=output-buffer-limit old_client=%s new_client=%s accepted=%d replayed=%d ordering_violations=0 duplicate_violations=0; history backend=in-memory fixture", oldID, newID, len(accepted)+2, replayed)
}
