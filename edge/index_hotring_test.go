package edge

import (
	"fmt"
	"testing"
)

func checkHotRing(t *testing.T, b *hotRingBucket) []*hotRingNode {
	t.Helper()
	if b.size == 0 {
		if b.head != nil {
			t.Fatal("empty ring retained head")
		}
		return nil
	}
	nodes := make([]*hotRingNode, 0, b.size)
	seen := make(map[*hotRingNode]bool)
	wraps := 0
	n := b.head
	for j := 0; j < b.size; j++ {
		if n == nil || !n.linked || seen[n] {
			t.Fatalf("broken ring at position=%d", j)
		}
		seen[n] = true
		nodes = append(nodes, n)
		if hotRingCompare(n.tag, n.room, n.next) >= 0 {
			wraps++
		}
		n = n.next
	}
	if n != b.head || wraps != 1 {
		t.Fatalf("ring not circular or sorted: wraps=%d", wraps)
	}
	return nodes
}

func TestHotRingCollisionInsertionMissAndHeadDeletion(t *testing.T) {
	idx := newHotRingIndex(1)
	c := &Connection{UID: "test"}
	// 这对完整字符串具有相同 FNV-1a 32-bit tag。
	_, tagA := idx.bucket("costarring")
	_, tagB := idx.bucket("liquid")
	if tagA != tagB {
		t.Fatalf("collision fixture mismatch: %08x %08x", tagA, tagB)
	}
	rooms := []string{"middle", "costarring", "liquid", "a", "z", "", "room-999"}
	for _, room := range rooms {
		idx.Add(room, c)
		checkHotRing(t, &idx.buckets[0])
	}
	b := &idx.buckets[0]
	nodes := checkHotRing(t, b)
	// 每个可能头都必须支持同 tag 命中、正常命中和不同位置的未命中。
	for _, head := range nodes {
		b.head = head
		for _, room := range rooms {
			_, tag := idx.bucket(room)
			if got := b.find(tag, room); got == nil || got.room != room {
				t.Fatalf("head=%q room=%q lookup failed", head.room, room)
			}
		}
		for j := 0; j < 100; j++ {
			room := fmt.Sprintf("missing-%d", j)
			_, tag := idx.bucket(room)
			if b.find(tag, room) != nil {
				t.Fatalf("false hit: %q", room)
			}
		}
	}
	for b.head != nil {
		room := b.head.room
		idx.Remove(room, c)
		checkHotRing(t, b)
		if len(idx.Snapshot(room)) != 0 {
			t.Fatalf("deleted head %q still present", room)
		}
	}
	if len(idx.Rooms(c)) != 0 {
		t.Fatal("reverse index leaked after deleting all heads")
	}
	idx.Add("again", c)
	checkHotRing(t, b)
}

func sampleTestRing(size int) (*hotRingBucket, []*hotRingNode) {
	b := &hotRingBucket{}
	nodes := make([]*hotRingNode, size)
	for j := range nodes {
		nodes[j] = &hotRingNode{tag: uint32(j), room: fmt.Sprint(j)}
		b.insert(nodes[j])
	}
	return b, nodes
}

func TestHotRingSampleChoosesExpectedDistanceNotHottest(t *testing.T) {
	b, nodes := sampleTestRing(5)
	b.head = nodes[4]
	for j := 0; j < hotRingSampleEvery; j++ {
		b.adjust(nodes[0], b.observe(nodes[0]))
	}
	if !b.active || b.samples.Load() != 0 {
		t.Fatal("periodic cold hit did not start an empty sampling window")
	}
	for _, n := range []*hotRingNode{nodes[0], nodes[0], nodes[1], nodes[1], nodes[1]} {
		b.adjust(n, b.observe(n))
	}
	// 从0出发代价3，从最热的1出发代价8；最热项不是最优头。
	if b.head != nodes[0] || b.active || b.samples.Load() != 0 {
		t.Fatalf("head=%s active=%v samples=%d", b.head.room, b.active, b.samples.Load())
	}
	for _, n := range nodes {
		if n.count.Load() != 0 {
			t.Fatal("sample count not reset")
		}
	}
	for j := 0; j < hotRingSampleEvery*2; j++ {
		b.adjust(b.head, b.observe(b.head))
	}
	if b.active {
		t.Fatal("head hits started a new sample")
	}
}

func TestHotRingOptimalHeadAgainstExhaustiveCost(t *testing.T) {
	// 4节点、每项0..3次，共256种分布；逐候选暴力算式(6)核验O(n)递推。
	for distribution := 0; distribution < 256; distribution++ {
		b, nodes := sampleTestRing(4)
		value := distribution
		for _, n := range nodes {
			n.count.Store(uint64(value % 4))
			value /= 4
		}
		best, bestCost := nodes[0], ^uint64(0)
		for pos, n := range nodes {
			var cost uint64
			for j, candidate := range nodes {
				cost += uint64((j-pos+len(nodes))%len(nodes)) * candidate.count.Load()
			}
			if cost < bestCost {
				best, bestCost = n, cost
			}
		}
		b.chooseHead()
		if b.head != best {
			t.Fatalf("distribution=%d got=%s want=%s", distribution, b.head.room, best.room)
		}
	}
}

func TestHotRingDriftTracksNewHotRoom(t *testing.T) {
	idx := newHotRingIndex(1)
	c := &Connection{}
	for j := 0; j < 12; j++ {
		idx.Add(fmt.Sprintf("room-%02d", j), c)
	}
	b := &idx.buckets[0]
	for phase := 0; phase < 6; phase++ {
		target := b.head.next.next.room
		for op := 0; op < hotRingSampleEvery+b.size; op++ {
			if len(idx.Snapshot(target)) != 1 {
				t.Fatal("drift lost subscription")
			}
		}
		if b.head.room != target || b.active {
			t.Fatalf("phase=%d head=%s target=%s active=%v", phase, b.head.room, target, b.active)
		}
		checkHotRing(t, b)
	}
}

func TestHotRingTopologyChangeCancelsSample(t *testing.T) {
	idx := newHotRingIndex(1)
	c := &Connection{}
	for _, room := range []string{"a", "b", "c"} {
		idx.Add(room, c)
	}
	b := &idx.buckets[0]
	b.active = true
	b.samples.Store(1)
	b.head.count.Store(1)
	idx.Add("d", c)
	if b.active || b.samples.Load() != 0 {
		t.Fatal("insertion retained obsolete sampling window")
	}
	b.active = true
	b.samples.Store(1)
	b.head.count.Store(1)
	idx.Remove(b.head.room, c)
	if b.active || b.samples.Load() != 0 {
		t.Fatal("deletion retained obsolete sampling window")
	}
	for _, n := range checkHotRing(t, b) {
		if n.count.Load() != 0 {
			t.Fatal("topology change retained sample count")
		}
	}
}
