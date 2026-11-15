// Package lab 装配受控 loopback 实验；不是生产部署配置或认证实现。
package lab

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/YansIlinta/X-Plore/edge"
	"github.com/YansIlinta/X-Plore/fanout"
	"github.com/YansIlinta/X-Plore/internal/command"
	"github.com/YansIlinta/X-Plore/room"
	"github.com/redis/go-redis/v9"
	"io"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
)

type Config struct {
	Archive  *ArchiveConfig `json:"archive,omitempty"`
	Fanout   FanoutConfig   `json:"fanout"`
	Counters *CounterConfig `json:"counters,omitempty"`
	Listen   string         `json:"listen"`
	Room     RoomConfig     `json:"room"`
	Edge     EdgeConfig     `json:"edge_runtime"`
}
type CounterConfig struct {
	Addr   string `json:"addr"`
	Prefix string `json:"prefix"`
}

type FanoutConfig struct {
	Transport string              `json:"transport"`
	Redis     fanout.RedisOptions `json:"redis"`
}
type RoomConfig struct {
	ID         string            `json:"id"`
	Group      string            `json:"group"`
	RaftListen string            `json:"raft_listen"`
	Peers      map[string]string `json:"peers"`
	Members    map[string]string `json:"members"`
	WAL        string            `json:"wal"`
	DB         string            `json:"db"`
}
type EdgeConfig struct {
	Edge    edge.Config `json:"edge"`
	Members []string    `json:"members"`
	Live    string      `json:"live"`
	// 仅实验固定身份；线上鉴权应替换 edge.Authenticate。
	UID   string `json:"uid"`
	Scope string `json:"scope"`
}

func loopback(address string) error {
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		return err
	}
	ip := net.ParseIP(host)
	if ip == nil || !ip.IsLoopback() {
		return fmt.Errorf("lab runtime requires loopback address: %s", address)
	}
	return nil
}

func Run(role string, args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 || !strings.HasPrefix(args[0], "-runtime-config") {
		return command.Run(role, args, stdout, stderr)
	}
	var path string
	if args[0] == "-runtime-config" && len(args) == 2 {
		path = args[1]
	} else if len(args) == 1 && strings.HasPrefix(args[0], "-runtime-config=") {
		path = strings.TrimPrefix(args[0], "-runtime-config=")
	} else {
		fmt.Fprintln(stderr, "usage: -runtime-config <loopback-lab.json>")
		return 2
	}
	file, err := os.Open(path)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 2
	}
	var cfg Config
	decoder := json.NewDecoder(file)
	decoder.DisallowUnknownFields()
	err = decoder.Decode(&cfg)
	if err == nil {
		var trailing any
		if trailingErr := decoder.Decode(&trailing); trailingErr != io.EOF {
			if trailingErr == nil {
				err = fmt.Errorf("trailing JSON value")
			} else {
				err = trailingErr
			}
		}
	}
	closeErr := file.Close()
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 2
	}
	if closeErr != nil {
		fmt.Fprintln(stderr, closeErr)
		return 2
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err = Serve(ctx, role, cfg); err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	return 0
}

func Serve(ctx context.Context, role string, cfg Config) error {
	if cfg.Fanout.Transport == "" {
		cfg.Fanout.Transport = "redis_pubsub"
	}
	if cfg.Fanout.Transport != "direct" && cfg.Fanout.Transport != "redis_pubsub" {
		return fmt.Errorf("unsupported fanout transport %q", cfg.Fanout.Transport)
	}
	if err := loopback(cfg.Listen); err != nil {
		return err
	}
	if cfg.Archive != nil {
		if err := cfg.Archive.validate(role); err != nil {
			return err
		}
	}
	switch role {
	case "archived":
		return serveArchive(ctx, cfg)
	case "roomd":
		return serveRoom(ctx, cfg)
	case "edged":
		ec := cfg.Edge.Edge
		if cfg.Edge.UID != "" {
			ec.Authenticate = func(*http.Request) (edge.Identity, error) {
				return edge.Identity{UID: cfg.Edge.UID, Scope: cfg.Edge.Scope}, nil
			}
		}
		backend := NewBackend(cfg.Edge.Members)
		var live fanout.LiveTransport = newDirectSource(cfg.Edge.Live, backend)
		if cfg.Fanout.Transport == "redis_pubsub" {
			redisTransport, err := fanout.NewRedisTransport(cfg.Fanout.Redis)
			if err != nil {
				return err
			}
			defer redisTransport.Close()
			live = &redisSource{transport: redisTransport, backend: backend}
		}
		counters := cfg.Counters
		if counters == nil && cfg.Fanout.Transport == "redis_pubsub" {
			counters = &CounterConfig{}
		}
		if counters != nil {
			addr, prefix := counters.Addr, counters.Prefix
			if addr == "" {
				addr = cfg.Fanout.Redis.Addr
			}
			if prefix == "" && cfg.Fanout.Redis.Environment != "" {
				prefix = "xplore:" + cfg.Fanout.Redis.Environment
			}
			if addr == "" || prefix == "" {
				return fmt.Errorf("counter Redis address and prefix required")
			}
			store := room.NewRedisCounterStore(&redis.Options{Addr: addr}, prefix, requestTimeout)
			defer store.Close()
			ec.CounterStore = store
		}
		server, err := edge.New(ec, backend, live)
		if err != nil {
			return err
		}
		defer server.Close()
		mux := http.NewServeMux()
		mux.HandleFunc("/health", health)
		mux.Handle("/", server)
		return serveHTTP(ctx, cfg.Listen, mux)
	default:
		return fmt.Errorf("unknown lab role %q", role)
	}
}
func health(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) }
func serveHTTP(ctx context.Context, address string, handler http.Handler) error {
	protocols := new(http.Protocols)
	protocols.SetHTTP1(true)
	protocols.SetUnencryptedHTTP2(true)
	server := &http.Server{Addr: address, Handler: handler, ReadHeaderTimeout: requestTimeout, Protocols: protocols}
	done := make(chan struct{})
	defer close(done)
	go func() {
		select {
		case <-ctx.Done():
			server.Close()
		case <-done:
		}
	}()
	err := server.ListenAndServe()
	if err == http.ErrServerClosed {
		return nil
	}
	return err
}

// direct 长流强制 h2c，不静默降级 HTTP/1。
func HTTP2Client() *http.Client {
	protocols := new(http.Protocols)
	protocols.SetUnencryptedHTTP2(true)
	return &http.Client{Transport: &http.Transport{Protocols: protocols, DialContext: (&net.Dialer{Timeout: requestTimeout}).DialContext, ResponseHeaderTimeout: requestTimeout}}
}
