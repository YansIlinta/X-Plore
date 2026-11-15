package raft

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"sync"
	"time"
)

// Transport 用 HTTP/JSON 传递固定组的 Raft 消息，不依赖业务协议。
// 每个成员只有一个发送工人；队列满时由 Raft 心跳再次探测，避免慢链路阻塞 FSM。
type Transport struct {
	id       string
	peers    map[string]string
	listener net.Listener
	server   *http.Server
	client   *http.Client
	queues   map[string]chan Message
	handle   func(context.Context, Message) (Message, error)
	cancel   context.CancelFunc
	workers  sync.WaitGroup
}

func NewTransport(id string, peers map[string]string, listener net.Listener) (*Transport, error) {
	t := &Transport{id: id, listener: listener, peers: make(map[string]string), queues: make(map[string]chan Message)}
	for peer, address := range peers {
		if peer != id {
			t.peers[peer] = address
			t.queues[peer] = make(chan Message, 1)
		}
	}
	t.client = &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: 1}, Timeout: 3 * time.Second}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /raft", t.serve)
	t.server = &http.Server{Handler: mux, ReadHeaderTimeout: time.Second, ReadTimeout: time.Second, WriteTimeout: 5 * time.Second}
	return t, nil
}

func (t *Transport) start(ctx context.Context, handle func(context.Context, Message) (Message, error), deliver func(context.Context, Message) error) <-chan error {
	ctx, t.cancel = context.WithCancel(ctx)
	t.handle = handle
	result := make(chan error, 1)
	for peer, queue := range t.queues {
		t.workers.Add(1)
		go func(address string, queue <-chan Message) {
			defer t.workers.Done()
			for {
				select {
				case <-ctx.Done():
					return
				case m := <-queue:
					response, err := callRaft(ctx, t.client, address, m)
					// 网络错误不等于 Raft 拒绝，不能据此移动 match/next。
					if err == nil {
						if err = deliver(ctx, response); err != nil && ctx.Err() == nil {
							select {
							case result <- err:
							default:
							}
							return
						}
					}
				}
			}
		}(t.peers[peer], queue)
	}
	go func() {
		err := t.server.Serve(t.listener)
		if !errors.Is(err, http.ErrServerClosed) {
			select {
			case result <- err:
			default:
			}
		}
	}()
	return result
}

func (t *Transport) send(m Message) {
	select {
	case t.queues[m.To] <- m:
	default:
	}
}

func (t *Transport) close() error {
	if t.cancel != nil {
		t.cancel()
	}
	err := t.server.Close()
	listenerErr := t.listener.Close()
	if errors.Is(listenerErr, net.ErrClosed) {
		listenerErr = nil
	}
	t.workers.Wait()
	t.client.CloseIdleConnections()
	return errors.Join(err, listenerErr)
}

func callRaft(ctx context.Context, client *http.Client, address string, m Message) (Message, error) {
	timeout := 300 * time.Millisecond
	if m.Type == InstallSnapshot && m.Done {
		// 最后一个块要等整个快照校验、检查点 fsync 和 FSM Restore 后才可确认。
		timeout = 3 * time.Second
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	data, err := json.Marshal(m)
	if err != nil {
		return Message{}, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+address+"/raft", bytes.NewReader(data))
	if err != nil {
		return Message{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	response, err := client.Do(req)
	if err != nil {
		return Message{}, err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return Message{}, fmt.Errorf("raft: peer HTTP status %d", response.StatusCode)
	}
	var out Message
	if err := json.NewDecoder(response.Body).Decode(&out); err != nil {
		return Message{}, err
	}
	// 相关性来自当前调用，不能由远端响应把复制窗口对应到另一个请求。
	out.From, out.To, out.RequestID, out.PrevIndex = m.To, m.From, m.RequestID, m.PrevIndex
	return out, nil
}

func (t *Transport) serve(w http.ResponseWriter, req *http.Request) {
	var m Message
	if err := json.NewDecoder(req.Body).Decode(&m); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if _, ok := t.peers[m.From]; !ok || m.To != t.id || (m.Type != RequestVote && m.Type != AppendEntries && m.Type != InstallSnapshot) {
		http.Error(w, "invalid member or request", http.StatusBadRequest)
		return
	}
	response, err := t.handle(req.Context(), m)
	if err != nil {
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(response); err != nil {
		return // 对端已关闭连接；原请求的持久化结果不能撤回。
	}
}
