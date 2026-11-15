package edge

import (
	"hash/fnv"
	"sync"
	"sync/atomic"
)

const hotRingSampleEvery = 5

type hotRingNode struct {
	tag     uint32
	room    string
	next    *hotRingNode
	members map[*Connection]struct{}
	count   atomic.Uint64
	linked  bool
}

type hotRingBucket struct {
	sync.RWMutex
	head     *hotRingNode
	size     int
	requests atomic.Uint64
	active   bool
	samples  atomic.Uint64
}

type hotRingIndex struct {
	buckets   []hotRingBucket
	reverseMu sync.RWMutex
	reverse   map[*Connection]map[string]struct{}
}

func newHotRingIndex(n int) *hotRingIndex {
	return &hotRingIndex{buckets: make([]hotRingBucket, n), reverse: make(map[*Connection]map[string]struct{})}
}

func (i *hotRingIndex) bucket(room string) (*hotRingBucket, uint32) {
	h := fnv.New32a()
	_, _ = h.Write([]byte(room))
	tag := h.Sum32()
	return &i.buckets[int(tag)%len(i.buckets)], tag
}

func hotRingCompare(tag uint32, room string, n *hotRingNode) int {
	if tag < n.tag || tag == n.tag && room < n.room {
		return -1
	}
	if tag > n.tag || tag == n.tag && room > n.room {
		return 1
	}
	return 0
}

// 有序环的相邻项夹住待查项时即可判定未命中；完整 room 打破 tag 碰撞。
func (b *hotRingBucket) find(tag uint32, room string) *hotRingNode {
	if b.head == nil {
		return nil
	}
	n := b.head
	cmp := hotRingCompare(tag, room, n)
	for {
		if cmp == 0 {
			return n
		}
		next := n.next
		if next == b.head {
			return nil
		}
		nextCmp := hotRingCompare(tag, room, next)
		wrapped := hotRingCompare(n.tag, n.room, next) > 0
		if !wrapped && cmp > 0 && nextCmp < 0 || wrapped && (cmp > 0 || nextCmp < 0) {
			return nil
		}
		n, cmp = next, nextCmp
	}
}

func (b *hotRingBucket) insert(n *hotRingNode) {
	if b.head == nil {
		n.next = n
		b.head = n
	} else {
		p := b.head
		for {
			next := p.next
			after := hotRingCompare(n.tag, n.room, p) > 0
			before := hotRingCompare(n.tag, n.room, next) < 0
			wrapped := hotRingCompare(p.tag, p.room, next) >= 0
			if !wrapped && after && before || wrapped && (after || before) {
				n.next, p.next = next, n
				break
			}
			p = next
		}
	}
	n.linked = true
	b.size++
}

func (b *hotRingBucket) unlink(n *hotRingNode) {
	if b.size == 1 {
		b.head = nil
	} else {
		p := n.next
		for p.next != n {
			p = p.next
		}
		p.next = n.next
		if b.head == n {
			b.head = n.next
		}
	}
	n.linked = false
	b.size--
}

const (
	hotRingNoAdjustment = iota
	hotRingStartSample
	hotRingFinishSample
)

// 持有桶读锁时，仅采样计数用原子操作；重置和调头一定持有桶写锁。
// R=5 改为每桶计数，避免 Go goroutine 绑定线程；未命中不进入成功访问分布。
func (b *hotRingBucket) observe(n *hotRingNode) int {
	request := b.requests.Add(1)
	if n == nil || b.size < 2 {
		return hotRingNoAdjustment
	}
	if b.active {
		n.count.Add(1)
		if b.samples.Add(1) >= uint64(b.size) {
			return hotRingFinishSample
		}
	} else if request%hotRingSampleEvery == 0 && n != b.head {
		return hotRingStartSample
	}
	return hotRingNoAdjustment
}

func (b *hotRingBucket) adjust(n *hotRingNode, action int) {
	switch action {
	case hotRingStartSample:
		if !b.active && n.linked && n != b.head && b.size > 1 {
			b.active = true
		}
	case hotRingFinishSample:
		if b.active && b.samples.Load() >= uint64(b.size) {
			b.chooseHead()
			b.resetSample()
		}
	}
}

// 论文式(6)的最小期望环距离；递推 C(next)=C(cur)-N+size*count(cur)。
// 先加后减避免无符号下溢；平局保留当前头，避免无收益的移动。
func (b *hotRingBucket) chooseHead() {
	var total, cost uint64
	n := b.head
	for distance := 0; distance < b.size; distance++ {
		count := n.count.Load()
		total += count
		cost += uint64(distance) * count
		n = n.next
	}
	best, bestCost := b.head, cost
	n = b.head
	for position := 1; position < b.size; position++ {
		cost = cost + uint64(b.size)*n.count.Load() - total
		n = n.next
		if cost < bestCost {
			best, bestCost = n, cost
		}
	}
	b.head = best
}

func (b *hotRingBucket) resetSample() {
	if !b.active {
		return
	}
	n := b.head
	for j := 0; j < b.size; j++ {
		n.count.Store(0)
		n = n.next
	}
	b.samples.Store(0)
	b.active = false
}

func (i *hotRingIndex) Add(room string, c *Connection) {
	b, tag := i.bucket(room)
	b.Lock()
	n := b.find(tag, room)
	if n == nil {
		// 环规模变化会使采样目标和距离失效，下一次冷命中重新启动窗口。
		b.resetSample()
		n = &hotRingNode{tag: tag, room: room, members: make(map[*Connection]struct{})}
		b.insert(n)
		b.observe(nil)
	} else {
		b.adjust(n, b.observe(n))
	}
	n.members[c] = struct{}{}
	i.reverseMu.Lock()
	if i.reverse[c] == nil {
		i.reverse[c] = make(map[string]struct{})
	}
	i.reverse[c][room] = struct{}{}
	i.reverseMu.Unlock()
	b.Unlock()
}

func (i *hotRingIndex) Remove(room string, c *Connection) {
	b, tag := i.bucket(room)
	b.Lock()
	n := b.find(tag, room)
	if n != nil {
		delete(n.members, c)
		if len(n.members) == 0 {
			b.resetSample()
			b.unlink(n)
			b.observe(nil)
		} else {
			b.adjust(n, b.observe(n))
		}
	} else {
		b.observe(nil)
	}
	i.reverseMu.Lock()
	delete(i.reverse[c], room)
	if len(i.reverse[c]) == 0 {
		delete(i.reverse, c)
	}
	i.reverseMu.Unlock()
	b.Unlock()
}

func (i *hotRingIndex) Snapshot(room string) []*Connection {
	b, tag := i.bucket(room)
	b.RLock()
	n := b.find(tag, room)
	var result []*Connection
	if n != nil {
		result = make([]*Connection, 0, len(n.members))
		for c := range n.members {
			result = append(result, c)
		}
	}
	action := b.observe(n)
	b.RUnlock()
	if action != hotRingNoAdjustment {
		b.Lock()
		b.adjust(n, action)
		b.Unlock()
	}
	return result
}

func (i *hotRingIndex) Rooms(c *Connection) []string {
	i.reverseMu.RLock()
	defer i.reverseMu.RUnlock()
	result := make([]string, 0, len(i.reverse[c]))
	for room := range i.reverse[c] {
		result = append(result, room)
	}
	return result
}
