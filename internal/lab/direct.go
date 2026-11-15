package lab

import (
	"context"
	"errors"
	"github.com/YansIlinta/X-Plore/api"
	"github.com/YansIlinta/X-Plore/fanout"
	"net/http"
	"sync"
)

type directSource struct {
	mu       sync.Mutex
	endpoint string
	backend  *Backend
	client   *http.Client
}

func newDirectSource(endpoint string, backend *Backend) fanout.LiveTransport {
	return &directSource{endpoint: endpoint, backend: backend, client: HTTP2Client()}
}
func (s *directSource) Open(ctx context.Context, req fanout.OpenRequest) (fanout.Stream, error) {
	s.mu.Lock()
	endpoint := s.endpoint
	s.mu.Unlock()
	stream, err := fanout.NewHTTPTransport(endpoint, s.client).Open(ctx, req)
	if err == nil {
		return stream, nil
	}
	var status *api.StatusError
	if errors.As(err, &status) && status.Code != api.CodeNotLeader && status.Code != api.CodeUnavailable && status.Code != api.CodeUnknown {
		return nil, err
	}
	// Live 可以重新订阅；不把这个恢复策略用在 Append 的网络歧义上。
	leader, lookupErr := s.backend.discover(ctx)
	if lookupErr != nil {
		return nil, lookupErr
	}
	endpoint = leader + "/tail"
	s.mu.Lock()
	s.endpoint = endpoint
	s.mu.Unlock()
	return fanout.NewHTTPTransport(endpoint, s.client).Open(ctx, req)
}
