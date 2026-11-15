package edge

import (
	"context"
	"github.com/gorilla/websocket"
	"sync"
)

// queue 按实际编码字节计量；广播只放共享不可变字节的引用，不等待 Socket。
type outbound struct {
	kind int
	data []byte
}
type byteQueue struct {
	mu        sync.Mutex
	max, used uint64
	items     []outbound
	wake      chan struct{}
}

func newByteQueue(max uint64) *byteQueue   { return &byteQueue{max: max, wake: make(chan struct{}, 1)} }
func (q *byteQueue) push(data []byte) bool { return q.pushFrame(websocket.TextMessage, data) }
func (q *byteQueue) pushFrame(kind int, data []byte) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if uint64(len(data)+14) > q.max-q.used {
		return false
	}
	q.items = append(q.items, outbound{kind, data})
	q.used += uint64(len(data) + 14)
	select {
	case q.wake <- struct{}{}:
	default:
	}
	return true
}
func (q *byteQueue) pop(ctx context.Context) (outbound, error) {
	for {
		q.mu.Lock()
		if len(q.items) > 0 {
			data := q.items[0]
			q.items[0] = outbound{}
			q.items = q.items[1:]
			q.used -= uint64(len(data.data) + 14)
			q.mu.Unlock()
			return data, nil
		}
		q.mu.Unlock()
		select {
		case <-ctx.Done():
			return outbound{}, ctx.Err()
		case <-q.wake:
		}
	}
}

func (q *byteQueue) tryPop() (outbound, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.items) == 0 {
		return outbound{}, false
	}
	frame := q.items[0]
	q.items[0] = outbound{}
	q.items = q.items[1:]
	q.used -= uint64(len(frame.data) + 14)
	return frame, true
}
