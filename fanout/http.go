package fanout

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sync"
	"time"

	"github.com/YansIlinta/X-Plore/api"
)

type streamFrame struct {
	Session  string           `json:"session,omitempty"`
	Request  *OpenRequest     `json:"request,omitempty"`
	Delivery *Delivery        `json:"delivery,omitempty"`
	Error    *api.StatusError `json:"error,omitempty"`
}

type grantRequest struct {
	Bytes uint64 `json:"bytes"`
}

type streamHandler struct {
	source   LiveTransport
	mu       sync.Mutex
	sessions map[string]Stream
}

// StreamHandler 的数据流与grant共享HTTP/2连接；会话随长流断开立即释放。
// TLS或受控loopback h2c由服务装配层决定，不能把此内部端点公开。
func StreamHandler(source LiveTransport) http.Handler {
	return &streamHandler{source: source, sessions: make(map[string]Stream)}
}

func wireError(err error) *api.StatusError {
	var status *api.StatusError
	if errors.As(err, &status) {
		return status
	}
	return &api.StatusError{Code: api.CodeUnavailable, Message: err.Error()}
}

func writeStreamError(w http.ResponseWriter, code int, err error) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(streamFrame{Error: wireError(err)})
}

func (h *streamHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if session := r.URL.Query().Get("session"); session != "" {
		h.control(w, r, session)
		return
	}
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeStreamError(w, http.StatusMethodNotAllowed, transportError(api.CodeUnsupported, "POST required"))
		return
	}
	var request OpenRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&request); err != nil {
		writeStreamError(w, http.StatusBadRequest, transportError(api.CodeInvalidConfig, err.Error()))
		return
	}
	s, err := h.source.Open(r.Context(), request)
	if err != nil {
		writeStreamError(w, http.StatusConflict, err)
		return
	}
	defer s.Close()
	var token [16]byte
	if _, err = rand.Read(token[:]); err != nil {
		writeStreamError(w, http.StatusInternalServerError, err)
		return
	}
	id := hex.EncodeToString(token[:])
	h.mu.Lock()
	if len(h.sessions) >= 4096 {
		h.mu.Unlock()
		writeStreamError(w, http.StatusServiceUnavailable, transportError(api.CodeBusy, "direct stream session capacity exceeded"))
		return
	}
	h.sessions[id] = s
	h.mu.Unlock()
	defer func() { h.mu.Lock(); delete(h.sessions, id); h.mu.Unlock() }()
	if resolved, ok := s.(ResolvedStream); ok {
		request = resolved.Request()
	}
	w.Header().Set("Content-Type", "application/x-ndjson")
	w.Header().Set("Cache-Control", "no-store")
	controller := http.NewResponseController(w)
	encoder := json.NewEncoder(w)
	write := func(frame streamFrame) error {
		if err := controller.SetWriteDeadline(time.Now().Add(10 * time.Second)); err != nil {
			return err
		}
		if err := encoder.Encode(frame); err != nil {
			return err
		}
		if err := controller.Flush(); err != nil {
			return err
		}
		return controller.SetWriteDeadline(time.Time{})
	}
	if err = write(streamFrame{Session: id, Request: &request}); err != nil {
		return
	}
	for {
		d, err := s.Recv(r.Context())
		if err != nil {
			if r.Context().Err() == nil {
				_ = write(streamFrame{Error: wireError(err)})
			}
			return
		}
		if err := write(streamFrame{Delivery: &d}); err != nil {
			return
		}
	}
}

func (h *streamHandler) control(w http.ResponseWriter, r *http.Request, id string) {
	h.mu.Lock()
	s := h.sessions[id]
	h.mu.Unlock()
	if s == nil {
		writeStreamError(w, http.StatusGone, transportError(api.CodeNeedReplay, "live session ended"))
		return
	}
	var err error
	switch r.Method {
	case http.MethodPost:
		var grant grantRequest
		if err = json.NewDecoder(http.MaxBytesReader(w, r.Body, 1024)).Decode(&grant); err == nil {
			err = s.Grant(grant.Bytes)
		}
	case http.MethodDelete:
		err = s.Close()
	default:
		writeStreamError(w, http.StatusMethodNotAllowed, transportError(api.CodeUnsupported, "POST grant or DELETE required"))
		return
	}
	if err != nil {
		writeStreamError(w, http.StatusConflict, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

type httpTransport struct {
	endpoint string
	client   *http.Client
}

func NewHTTPTransport(endpoint string, client *http.Client) LiveTransport {
	if client == nil {
		client = http.DefaultClient
	}
	return &httpTransport{endpoint: endpoint, client: client}
}

type httpStream struct {
	transport *httpTransport
	request   OpenRequest
	session   string
	body      io.ReadCloser
	decoder   *json.Decoder
	ctx       context.Context
	cancel    context.CancelFunc
	once      sync.Once
}

func (t *httpTransport) Open(ctx context.Context, request OpenRequest) (Stream, error) {
	data, err := json.Marshal(request)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(ctx)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, t.endpoint, bytes.NewReader(data))
	if err != nil {
		cancel()
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	response, err := t.client.Do(req)
	if err != nil {
		cancel()
		return nil, err
	}
	decoder := json.NewDecoder(response.Body)
	var frame streamFrame
	if err = decoder.Decode(&frame); err == nil && frame.Error != nil {
		err = frame.Error
	}
	if err == nil && (response.StatusCode != http.StatusOK || frame.Session == "" || frame.Request == nil) {
		err = fmt.Errorf("live: invalid open response: HTTP %d", response.StatusCode)
	}
	if err != nil {
		response.Body.Close()
		cancel()
		return nil, err
	}
	return &httpStream{transport: t, request: *frame.Request, session: frame.Session, body: response.Body, decoder: decoder, ctx: ctx, cancel: cancel}, nil
}

func (s *httpStream) Request() OpenRequest {
	r := s.request
	r.Targets = append([]Target(nil), r.Targets...)
	return r
}

func (s *httpStream) Recv(ctx context.Context) (Delivery, error) {
	// 取消当前Recv同时取消整条live流；调用方以完整展示游标重开。
	stop := context.AfterFunc(ctx, s.cancel)
	defer stop()
	var frame streamFrame
	if err := s.decoder.Decode(&frame); err != nil {
		if ctx.Err() != nil {
			return Delivery{}, ctx.Err()
		}
		return Delivery{}, err
	}
	if frame.Error != nil {
		return Delivery{}, frame.Error
	}
	if frame.Delivery == nil {
		return Delivery{}, transportError(api.CodeUnavailable, "missing delivery frame")
	}
	return *frame.Delivery, nil
}

func (s *httpStream) Grant(n uint64) error {
	data, _ := json.Marshal(grantRequest{Bytes: n})
	u, err := url.Parse(s.transport.endpoint)
	if err != nil {
		return err
	}
	query := u.Query()
	query.Set("session", s.session)
	u.RawQuery = query.Encode()
	ctx, cancel := context.WithTimeout(s.ctx, 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u.String(), bytes.NewReader(data))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	response, err := s.transport.client.Do(req)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode == http.StatusNoContent {
		return nil
	}
	var frame streamFrame
	if err := json.NewDecoder(io.LimitReader(response.Body, 1<<20)).Decode(&frame); err != nil {
		return err
	}
	if frame.Error != nil {
		return frame.Error
	}
	return fmt.Errorf("live: invalid grant response: HTTP %d", response.StatusCode)
}

func (s *httpStream) Close() error {
	var err error
	s.once.Do(func() { s.cancel(); err = s.body.Close() })
	return err
}

var _ LiveTransport = (*httpTransport)(nil)
var _ ResolvedStream = (*httpStream)(nil)
