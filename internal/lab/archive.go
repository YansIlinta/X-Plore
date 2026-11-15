package lab

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/YansIlinta/X-Plore/api"
	"github.com/YansIlinta/X-Plore/archive"
	"github.com/YansIlinta/X-Plore/internal/raft"
	"github.com/YansIlinta/X-Plore/room"
	_ "github.com/go-sql-driver/mysql"
	_ "github.com/lib/pq"
)

// ArchiveConfig 仅装配真实外部适配器；内存工装不跨进程冒充共享历史。
type ArchiveConfig struct {
	Engine     string   `json:"engine"`
	Store      string   `json:"store"`
	DSNEnv     string   `json:"dsn_env"`
	Brokers    []string `json:"brokers"`
	Topic      string   `json:"topic"`
	Partitions int      `json:"partitions"`
	Consumer   string   `json:"consumer"`
	Generation uint64   `json:"generation,string"`
	MaxBytes   int      `json:"max_bytes"`
}

func (c *ArchiveConfig) validate(role string) error {
	if c.Engine == "" {
		c.Engine = "kafka"
	}
	if c.Store == "" {
		c.Store = "mysql"
	}
	if c.MaxBytes == 0 {
		c.MaxBytes = 1 << 20
	}
	if c.Engine != "kafka" || (c.Store != "mysql" && c.Store != "postgres") {
		return &api.StatusError{Code: api.CodeUnsupported, Message: "archive runtime requires kafka and mysql|postgres; memory is a component fixture"}
	}
	if len(c.Brokers) == 0 || c.Topic == "" || c.Partitions < 1 || c.Partitions > 64 || c.MaxBytes < 1 || c.MaxBytes > 1<<20 || c.DSNEnv == "" {
		return &api.StatusError{Code: api.CodeInvalidConfig, Message: "archive needs brokers/topic/1..64 fixed partitions/dsn_env and 1..1048576 max_bytes"}
	}
	if role == "archived" && (c.Consumer == "" || c.Generation == 0) {
		return &api.StatusError{Code: api.CodeInvalidConfig, Message: "archived requires consumer and positive operator-assigned generation"}
	}
	return nil
}
func openHistory(c ArchiveConfig) (*archive.SQLHistoryStore, *sql.DB, error) {
	dsn := os.Getenv(c.DSNEnv)
	if dsn == "" {
		return nil, nil, &api.StatusError{Code: api.CodeInvalidConfig, Message: "history DSN environment variable is empty"}
	}
	db, err := sql.Open(c.Store, dsn)
	if err != nil {
		return nil, nil, fmt.Errorf("invalid %s history connection configuration", c.Store)
	}
	db.SetMaxOpenConns(2)
	db.SetMaxIdleConns(2)
	db.SetConnMaxLifetime(3 * time.Minute)
	store, err := archive.NewSQLHistoryStore(db, c.Store)
	if err != nil {
		db.Close()
		return nil, nil, err
	}
	return store, db, nil
}
func openEventLog(ctx context.Context, c ArchiveConfig) (*archive.KafkaEventLog, error) {
	return archive.NewKafkaEventLog(ctx, archive.KafkaConfig{Brokers: c.Brokers, Topic: c.Topic, Partitions: c.Partitions})
}

// 只在这两个后台边界重试；主接纳不等待 broker/数据库。
func pauseArchive(ctx context.Context) bool {
	timer := time.NewTimer(250 * time.Millisecond)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
func (s *roomServer) exportCommitted(ctx context.Context, c ArchiveConfig) {
	var eventLog *archive.KafkaEventLog
	defer func() {
		if eventLog != nil {
			eventLog.Close()
		}
	}()
	for ctx.Err() == nil {
		step, cancel := context.WithTimeout(ctx, requestTimeout)
		state, err := s.runtime.Status(step)
		if err == nil && state.Role == raft.Leader {
			if eventLog == nil {
				eventLog, err = openEventLog(step, c)
			}
			if err == nil {
				exporter := archive.Exporter{Source: s.authority, Log: eventLog, Engine: c.Engine, Stream: c.Topic, Partitions: c.Partitions, MaxBytes: c.MaxBytes}
				_, err = exporter.Step(step)
			}
		}
		cancel()
		if err != nil && ctx.Err() == nil && !errors.Is(err, raft.ErrNotLeader) {
			log.Printf("archive exporter: %v", err)
		}
		if !pauseArchive(ctx) {
			return
		}
	}
}

type archiveProgress struct {
	mu        sync.Mutex
	Completed uint64    `json:"completed_records"`
	LastError string    `json:"last_error,omitempty"`
	Updated   time.Time `json:"updated"`
}

func (p *archiveProgress) record(n int, err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.Completed += uint64(n)
	p.LastError = ""
	if err != nil {
		p.LastError = err.Error()
	}
	p.Updated = time.Now()
}
func (p *archiveProgress) serve(w http.ResponseWriter, r *http.Request) {
	p.mu.Lock()
	defer p.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(p); err != nil {
		log.Printf("archive status response: %v", err)
	}
}
func serveArchive(parent context.Context, cfg Config) error {
	if cfg.Archive == nil {
		return &api.StatusError{Code: api.CodeInvalidConfig, Message: "archived requires archive configuration"}
	}
	c := *cfg.Archive
	history, db, err := openHistory(c)
	if err != nil {
		return err
	}
	defer db.Close()
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	progress := new(archiveProgress)
	done := make(chan struct{})
	go func() {
		defer close(done)
		var eventLog *archive.KafkaEventLog
		defer func() {
			if eventLog != nil {
				eventLog.Close()
			}
		}()
		ready := false
		for ctx.Err() == nil {
			step, stop := context.WithTimeout(ctx, requestTimeout)
			var err error
			if !ready {
				err = history.EnsureSchema(step)
				ready = err == nil
			}
			if err == nil && eventLog == nil {
				eventLog, err = openEventLog(step, c)
			}
			stop()
			total := 0
			if err == nil {
				// 固定分区逐一有界处理，单进程不积累每分区的无界待写队列。
				for partition := 0; partition < c.Partitions; partition++ {
					step, stop = context.WithTimeout(ctx, requestTimeout)
					worker := archive.Worker{Log: eventLog, History: history, Assignment: archive.Assignment{Consumer: c.Consumer, Source: archive.Source{Engine: c.Engine, Stream: c.Topic, Shard: strconv.Itoa(partition)}, Generation: c.Generation}, MaxBytes: c.MaxBytes}
					n, e := worker.Step(step)
					stop()
					total += n
					if e != nil {
						err = e
						break
					}
				}
			}
			progress.record(total, err)
			if err != nil && ctx.Err() == nil {
				log.Printf("archive worker: %v", err)
			}
			if !pauseArchive(ctx) {
				return
			}
		}
	}()
	mux := http.NewServeMux()
	mux.HandleFunc("/health", health)
	mux.HandleFunc("/archive-status", progress.serve)
	mux.HandleFunc("/history", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "POST required", http.StatusMethodNotAllowed)
			return
		}
		var req archive.PrefixRequest
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10)).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if req.MaxBytes < 1 || req.MaxBytes > 1<<20 {
			http.Error(w, "INVALID_CONFIG: history byte budget must be 1..1048576", http.StatusBadRequest)
			return
		}
		step, stop := context.WithTimeout(r.Context(), requestTimeout)
		defer stop()
		prefix, err := history.ReadPrefix(step, req)
		code := api.CodeOK
		message := ""
		if err != nil {
			code = api.CodeUnavailable
			message = err.Error()
			var status *api.StatusError
			if errors.As(err, &status) {
				code = status.Code
			}
		}
		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(struct {
			Code    api.Code       `json:"code"`
			Message string         `json:"message,omitempty"`
			Prefix  archive.Prefix `json:"prefix"`
		}{code, message, prefix}); err != nil {
			log.Printf("history response: %v", err)
		}
	})
	err = serveHTTP(ctx, cfg.Listen, mux)
	cancel()
	<-done
	return err
}

var _ archive.ExportSource = (*room.Authority)(nil)
