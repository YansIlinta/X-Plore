package lab

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"github.com/YansIlinta/X-Plore/api"
	"github.com/YansIlinta/X-Plore/fanout"
	"github.com/YansIlinta/X-Plore/internal/raft"
	"github.com/YansIlinta/X-Plore/room"
	"net/http"
	"sync"
	"time"
)

const requestTimeout = 3 * time.Second

type Request struct {
	Room      string               `json:"room"`
	UID       string               `json:"uid"`
	Scope     string               `json:"scope"`
	Owner     string               `json:"owner"`
	RequestID string               `json:"request_id"`
	Epoch     uint64               `json:"epoch"`
	Expected  uint64               `json:"expected"`
	Expires   uint64               `json:"expires"`
	Plan      fanout.CandidatePlan `json:"plan"`
	PlanID    string               `json:"plan_id"`
	Targets   []room.RetiredTarget `json:"targets"`
	Append    api.AppendRequest    `json:"append"`
	Range     api.ReadRangeRequest `json:"range"`
	Key       api.BusinessKey      `json:"key"`
}
type Reply struct {
	HTTP2TailOpens uint64               `json:"http2_tail_opens"`
	Code           api.Code             `json:"code"`
	Message        string               `json:"message,omitempty"`
	Hint           string               `json:"hint,omitempty"`
	Accepted       *api.AcceptResult    `json:"accepted,omitempty"`
	Head           api.ReadHead         `json:"head"`
	Range          api.ReadRangeResult  `json:"range"`
	Status         raft.Status          `json:"status"`
	Room           room.RoomState       `json:"room"`
	Lease          room.Lease           `json:"lease"`
	View           fanout.CommittedView `json:"view"`
	Clock          room.ClockState      `json:"clock"`
}

// Backend 只按已知组成员的明确提示重定向；网络歧义不重新接纳。
type Backend struct {
	Members  []string
	Client   *http.Client
	mu       sync.Mutex
	endpoint string
}

func NewBackend(members []string) *Backend {
	return &Backend{Members: append([]string(nil), members...), Client: &http.Client{Timeout: requestTimeout}}
}
func (b *Backend) Call(ctx context.Context, path string, input Request) (Reply, error) {
	if len(b.Members) == 0 {
		return Reply{}, &api.StatusError{Code: api.CodeUnavailable, Message: "no group members"}
	}
	b.mu.Lock()
	endpoint := b.endpoint
	b.mu.Unlock()
	if endpoint == "" {
		endpoint = b.Members[0]
	}
	for attempt := 0; attempt < 4; attempt++ {
		reply, err := Call(ctx, b.Client, endpoint, path, input)
		if err != nil {
			_, _ = b.discover(ctx)
			return reply, err
		}
		if reply.Code == api.CodeOK || reply.Code == api.CodeAccepted {
			b.mu.Lock()
			b.endpoint = endpoint
			b.mu.Unlock()
			return reply, nil
		}
		redirect := reply.Code == api.CodeNotLeader || reply.Code == api.CodeNotOwner
		known := false
		for _, member := range b.Members {
			if member == reply.Hint {
				known = true
			}
		}
		if !redirect || !known {
			return reply, &api.StatusError{Code: reply.Code, Message: reply.Message}
		}
		endpoint = reply.Hint
	}
	return Reply{}, &api.StatusError{Code: api.CodeUnavailable, Message: "redirect limit reached"}
}
func Call(ctx context.Context, client *http.Client, endpoint, path string, input Request) (Reply, error) {
	var reply Reply
	data, err := json.Marshal(input)
	if err != nil {
		return reply, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint+path, bytes.NewReader(data))
	if err != nil {
		return reply, err
	}
	req.Header.Set("Content-Type", "application/json")
	response, err := client.Do(req)
	if err != nil {
		return reply, &api.StatusError{Code: api.CodeUnknown, Message: err.Error()}
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return reply, fmt.Errorf("room HTTP %d", response.StatusCode)
	}
	err = json.NewDecoder(response.Body).Decode(&reply)
	if err != nil {
		return reply, &api.StatusError{Code: api.CodeUnknown, Message: err.Error()}
	}
	return reply, nil
}
func (b *Backend) Append(ctx context.Context, req api.AppendRequest) (api.AcceptResult, error) {
	reply, err := b.Call(ctx, "/append", Request{Append: req})
	if err != nil {
		return api.AcceptResult{}, err
	}
	if reply.Accepted == nil {
		return api.AcceptResult{}, fmt.Errorf("missing accepted result")
	}
	return *reply.Accepted, nil
}
func (b *Backend) ReadHead(ctx context.Context, id string) (api.ReadHead, error) {
	r, e := b.Call(ctx, "/head", Request{Room: id})
	return r.Head, e
}
func (b *Backend) ReadRange(ctx context.Context, req api.ReadRangeRequest) (api.ReadRangeResult, error) {
	r, e := b.Call(ctx, "/range", Request{Range: req})
	return r.Range, e
}
func (b *Backend) GetStatus(ctx context.Context, key api.BusinessKey) (api.AcceptResult, error) {
	r, e := b.Call(ctx, "/get", Request{Key: key})
	if e != nil {
		return api.AcceptResult{}, e
	}
	if r.Accepted == nil {
		return api.AcceptResult{Code: api.CodeUnknown}, nil
	}
	return *r.Accepted, nil
}

// 状态查询无接纳副作用；只采纳固定成员自己报告的 leader 身份。
func (b *Backend) discover(ctx context.Context) (string, error) {
	var last error
	for _, member := range b.Members {
		reply, err := Call(ctx, b.Client, member, "/status", Request{})
		if err != nil {
			last = err
			continue
		}
		if reply.Code == api.CodeOK && reply.Status.Role == raft.Leader {
			b.mu.Lock()
			b.endpoint = member
			b.mu.Unlock()
			return member, nil
		}
	}
	if last == nil {
		last = &api.StatusError{Code: api.CodeUnavailable, Message: "no known group leader"}
	}
	return "", last
}
