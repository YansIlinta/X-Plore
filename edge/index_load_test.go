package edge

import (
	"encoding/json"
	"fmt"
	"math"
	"os"
	"runtime"
	"sort"
	"testing"
	"time"
)

type indexLoadRecord struct {
	Kind              string   `json:"kind"`
	Impl              string   `json:"index.impl"`
	Rooms             int      `json:"rooms"`
	Buckets           int      `json:"buckets"`
	Zipf              float64  `json:"zipf"`
	WritePercent      int      `json:"write_percent"`
	Seed              int64    `json:"seed"`
	PlanHash          string   `json:"plan_sha256"`
	Operations        int      `json:"operations"`
	WarmupOperations  int      `json:"warmup_operations"`
	MeanNS            float64  `json:"mean_ns_per_op"`
	P99NS             int64    `json:"p99_ns"`
	ReadSamples       int      `json:"read_samples"`
	ReadP99NS         int64    `json:"read_p99_ns"`
	WriteSamples      int      `json:"write_samples"`
	WriteP99NS        int64    `json:"write_p99_ns"`
	RetainedHeapBytes int64    `json:"index_retained_heap_bytes"`
	Phase             *int     `json:"phase"`
	PhaseEndOperation *int     `json:"phase_end_operation"`
	HeadDistance      *float64 `json:"top32_weighted_head_distance"`
	InitialDistance   *float64 `json:"initial_top32_weighted_head_distance"`
	TrackingOps       *int     `json:"tracking_ops"`
}

func emitIndexLoadRecord(t *testing.T, record indexLoadRecord) {
	t.Helper()
	data, err := json.Marshal(record)
	if err != nil {
		t.Fatal(err)
	}
	fmt.Println(string(data))
}

func indexP99(samples []int64) int64 {
	if len(samples) == 0 {
		return 0
	}
	sort.Slice(samples, func(i, j int) bool { return samples[i] < samples[j] })
	return samples[int(math.Ceil(float64(len(samples))*0.99))-1]
}

func measureIndexOperations(f *indexFixture, idx SubscriptionIndex, ops []indexOperation, all, reads, writes []int64) (float64, int, int) {
	nr, nw := 0, 0
	var sum int64
	for n, op := range ops {
		start := time.Now()
		f.apply(idx, op)
		ns := time.Since(start).Nanoseconds()
		all[n] = ns
		sum += ns
		if op.write {
			writes[nw] = ns
			nw++
		} else {
			reads[nr] = ns
			nr++
		}
	}
	return float64(sum) / float64(len(ops)), nr, nw
}

func retainedIndex(t *testing.T, f *indexFixture, impl string, buckets int) (SubscriptionIndex, int64) {
	t.Helper()
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	idx, err := NewSubscriptionIndex(impl, buckets)
	if err != nil {
		t.Fatal(err)
	}
	f.populate(idx)
	runtime.GC()
	runtime.ReadMemStats(&after)
	runtime.KeepAlive(f)
	runtime.KeepAlive(idx)
	return idx, int64(after.HeapAlloc) - int64(before.HeapAlloc)
}

func TestIndexLoad(t *testing.T) {
	if os.Getenv("INDEX_LOAD") != "1" {
		t.Skip("set INDEX_LOAD=1 to run the serial synthetic load matrix")
	}
	buckets := indexExperimentInt(t, "INDEX_BUCKETS", 32)
	operations := indexExperimentInt(t, "INDEX_LOAD_OPS", 20000)
	for _, rooms := range []int{1000, 100000} {
		for _, skew := range []float64{0.8, 1, 1.2} {
			for _, writes := range []int{1, 10} {
				plan := makeIndexPlan(rooms, operations, writes, operations, skew, 17)
				for _, impl := range indexExperimentImpls(t) {
					t.Run(fmt.Sprintf("%s/rooms=%d/zipf=%.1f/rw=%d-%d", impl, rooms, skew, 100-writes, writes), func(t *testing.T) {
						f := makeIndexFixture(rooms)
						all, readNS, writeNS := make([]int64, operations), make([]int64, operations), make([]int64, operations)
						idx, retained := retainedIndex(t, f, impl, buckets)
						for n := 0; n < 20000; n++ {
							f.apply(idx, plan.ops[n%len(plan.ops)])
						}
						mean, nr, nw := measureIndexOperations(f, idx, plan.ops, all, readNS, writeNS)
						emitIndexLoadRecord(t, indexLoadRecord{Kind: "steady", Impl: impl, Rooms: rooms, Buckets: buckets, Zipf: skew, WritePercent: writes, Seed: 17, PlanHash: plan.hash, Operations: operations, WarmupOperations: 20000, MeanNS: mean, P99NS: indexP99(all), ReadSamples: nr, ReadP99NS: indexP99(readNS[:nr]), WriteSamples: nw, WriteP99NS: indexP99(writeNS[:nw]), RetainedHeapBytes: retained})
						runtime.KeepAlive(plan)
						runtime.KeepAlive(all)
						runtime.KeepAlive(readNS)
						runtime.KeepAlive(writeNS)
						runtime.KeepAlive(f)
						runtime.KeepAlive(idx)
					})
				}
			}
		}
	}
}

// 仅在窗口边界读诊断，不在索引热路径增加逐请求埋点或额外原子计数。
func indexHeadDistance(idx SubscriptionIndex, f *indexFixture, ranks []int, skew float64) *float64 {
	hot, ok := idx.(*hotRingIndex)
	if !ok {
		return nil
	}
	var weighted, weights float64
	for rank, room := range ranks[:min(32, len(ranks))] {
		b, _ := hot.bucket(f.keys[room])
		b.RLock()
		node, distance := b.head, 1
		for node.room != f.keys[room] {
			node = node.next
			distance++
		}
		b.RUnlock()
		weight := math.Pow(float64(rank+1), -skew)
		weighted += float64(distance) * weight
		weights += weight
	}
	value := weighted / weights
	return &value
}

func TestIndexDriftLoad(t *testing.T) {
	if os.Getenv("INDEX_LOAD") != "1" {
		t.Skip("set INDEX_LOAD=1 to run the synthetic drift load")
	}
	buckets := indexExperimentInt(t, "INDEX_BUCKETS", 32)
	phaseOps := indexExperimentInt(t, "INDEX_DRIFT_PHASE_OPS", 50000)
	windowOps := indexExperimentInt(t, "INDEX_DRIFT_WINDOW_OPS", 5000)
	if phaseOps%windowOps != 0 || phaseOps/windowOps < 3 {
		t.Fatal("INDEX_DRIFT_PHASE_OPS must contain at least 3 complete windows")
	}
	for _, rooms := range []int{1000, 100000} {
		plan := makeIndexPlan(rooms, phaseOps*4, 1, phaseOps, 1.2, 17)
		for _, impl := range indexExperimentImpls(t) {
			t.Run(fmt.Sprintf("%s/rooms=%d", impl, rooms), func(t *testing.T) {
				f := makeIndexFixture(rooms)
				all, readNS, writeNS := make([]int64, windowOps), make([]int64, windowOps), make([]int64, windowOps)
				idx, retained := retainedIndex(t, f, impl, buckets)
				for phase := 0; phase < 4; phase++ {
					initial := indexHeadDistance(idx, f, plan.ranks[phase], 1.2)
					streak := 0
					var tracked *int
					if initial != nil && *initial == 1 {
						alreadyAtHead := 0
						tracked = &alreadyAtHead
					}
					for end := windowOps; end <= phaseOps; end += windowOps {
						ops := plan.ops[phase*phaseOps+end-windowOps : phase*phaseOps+end]
						mean, nr, nw := measureIndexOperations(f, idx, ops, all, readNS, writeNS)
						distance := indexHeadDistance(idx, f, plan.ranks[phase], 1.2)
						if distance != nil && initial != nil && *initial > 1 && *distance <= 1+(*initial-1)/2 {
							streak++
						} else {
							streak = 0
						}
						// 头本身需一步，只对可缩短距离减半；连续三窗后记录确认边界。
						if streak == 3 && tracked == nil {
							confirmed := end
							tracked = &confirmed
						}
						emitIndexLoadRecord(t, indexLoadRecord{Kind: "drift_window", Impl: impl, Rooms: rooms, Buckets: buckets, Zipf: 1.2, WritePercent: 1, Seed: 17, PlanHash: plan.hash, Operations: windowOps, MeanNS: mean, P99NS: indexP99(all), ReadSamples: nr, ReadP99NS: indexP99(readNS[:nr]), WriteSamples: nw, WriteP99NS: indexP99(writeNS[:nw]), RetainedHeapBytes: retained, Phase: &phase, PhaseEndOperation: &end, HeadDistance: distance, InitialDistance: initial, TrackingOps: tracked})
					}
				}
				runtime.KeepAlive(plan)
				runtime.KeepAlive(all)
				runtime.KeepAlive(readNS)
				runtime.KeepAlive(writeNS)
				runtime.KeepAlive(f)
				runtime.KeepAlive(idx)
			})
		}
	}
}
