package edge

import (
	"fmt"
	"hash/fnv"
	"sync"
)

// SubscriptionIndex 返回脱离锁的成员快照；连接身份按指针区分，不按 UID 合并。
type SubscriptionIndex interface {
	Add(string, *Connection)
	Remove(string, *Connection)
	Snapshot(string) []*Connection
	Rooms(*Connection) []string
}

func NewSubscriptionIndex(impl string, buckets int) (SubscriptionIndex, error) {
	if buckets < 1 {
		return nil, fmt.Errorf("index buckets must be positive")
	}
	switch impl {
	case "", "gomap":
		return newMapIndex(buckets), nil
	case "hotring":
		return newHotRingIndex(buckets), nil
	default:
		return nil, fmt.Errorf("index.impl %q must be gomap or hotring", impl)
	}
}

type indexBucket struct {
	sync.RWMutex
	rooms map[string]map[*Connection]struct{}
}

type mapIndex struct {
	buckets   []indexBucket
	reverseMu sync.RWMutex
	reverse   map[*Connection]map[string]struct{}
}

func newMapIndex(n int) *mapIndex {
	idx := &mapIndex{buckets: make([]indexBucket, n), reverse: make(map[*Connection]map[string]struct{})}
	for i := range idx.buckets {
		idx.buckets[i].rooms = make(map[string]map[*Connection]struct{})
	}
	return idx
}
func (i *mapIndex) bucket(room string) *indexBucket {
	h := fnv.New32a()
	_, _ = h.Write([]byte(room))
	return &i.buckets[int(h.Sum32())%len(i.buckets)]
}
func (i *mapIndex) Add(room string, c *Connection) {
	b := i.bucket(room)
	b.Lock()
	if b.rooms[room] == nil {
		b.rooms[room] = make(map[*Connection]struct{})
	}
	b.rooms[room][c] = struct{}{}
	// 同一房间的正反向更新共享桶锁，避免 Add/Remove 交错后留下幽灵订阅。
	i.reverseMu.Lock()
	if i.reverse[c] == nil {
		i.reverse[c] = make(map[string]struct{})
	}
	i.reverse[c][room] = struct{}{}
	i.reverseMu.Unlock()
	b.Unlock()
}
func (i *mapIndex) Remove(room string, c *Connection) {
	b := i.bucket(room)
	b.Lock()
	delete(b.rooms[room], c)
	if len(b.rooms[room]) == 0 {
		delete(b.rooms, room)
	}
	i.reverseMu.Lock()
	delete(i.reverse[c], room)
	if len(i.reverse[c]) == 0 {
		delete(i.reverse, c)
	}
	i.reverseMu.Unlock()
	b.Unlock()
}
func (i *mapIndex) Snapshot(room string) []*Connection {
	b := i.bucket(room)
	b.RLock()
	defer b.RUnlock()
	result := make([]*Connection, 0, len(b.rooms[room]))
	for c := range b.rooms[room] {
		result = append(result, c)
	}
	return result
}
func (i *mapIndex) Rooms(c *Connection) []string {
	i.reverseMu.RLock()
	defer i.reverseMu.RUnlock()
	result := make([]string, 0, len(i.reverse[c]))
	for room := range i.reverse[c] {
		result = append(result, room)
	}
	return result
}
