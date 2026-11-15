package edge

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"math"
	"math/rand"
	"os"
	"runtime"
	"sort"
	"strconv"
	"testing"
)

type indexOperation struct {
	room  int
	write bool
}

type indexPlan struct {
	ops   []indexOperation
	ranks [][]int
	hash  string
}

// 有限 Zipf 支持 s<=1；随机 rank 映射避免热房恰巧匹配桶内 tag 顺序。
func makeIndexPlan(rooms, operations, writes, phaseOps int, skew float64, seed int64) indexPlan {
	rng := rand.New(rand.NewSource(seed))
	cdf := make([]float64, rooms)
	var total float64
	for r := range cdf {
		total += math.Pow(float64(r+1), -skew)
		cdf[r] = total
	}
	for r := range cdf {
		cdf[r] /= total
	}
	plan := indexPlan{ops: make([]indexOperation, operations)}
	perm := rng.Perm(rooms)
	phases := (operations + phaseOps - 1) / phaseOps
	for phase := 0; phase < phases; phase++ {
		mapping := make([]int, rooms)
		for rank := range mapping {
			mapping[rank] = perm[(rank+phase*(rooms/2+1))%rooms]
		}
		plan.ranks = append(plan.ranks, mapping)
	}
	hash := sha256.New()
	var encoded [9]byte
	for n := range plan.ops {
		rank := sort.SearchFloat64s(cdf, rng.Float64())
		if rank == rooms {
			rank--
		}
		op := indexOperation{room: plan.ranks[n/phaseOps][rank], write: n%100 < writes}
		plan.ops[n] = op
		binary.LittleEndian.PutUint64(encoded[:8], uint64(op.room))
		encoded[8] = 0
		if op.write {
			encoded[8] = 1
		}
		_, _ = hash.Write(encoded[:])
	}
	plan.hash = fmt.Sprintf("%x", hash.Sum(nil))
	return plan
}

type indexFixture struct {
	keys   []string
	base   []Connection
	extra  []Connection
	joined []bool
}

func makeIndexFixture(rooms int) *indexFixture {
	f := &indexFixture{keys: make([]string, rooms), base: make([]Connection, rooms), extra: make([]Connection, rooms), joined: make([]bool, rooms)}
	for r := range f.keys {
		f.keys[r] = fmt.Sprintf("room-%08d", r)
	}
	return f
}

func (f *indexFixture) populate(idx SubscriptionIndex) {
	for r, key := range f.keys {
		idx.Add(key, &f.base[r])
	}
}

func (f *indexFixture) apply(idx SubscriptionIndex, op indexOperation) int {
	r := op.room
	if !op.write {
		return len(idx.Snapshot(f.keys[r]))
	}
	if f.joined[r] {
		idx.Remove(f.keys[r], &f.extra[r])
	} else {
		idx.Add(f.keys[r], &f.extra[r])
	}
	f.joined[r] = !f.joined[r]
	return 0
}

func indexExperimentImpls(t testing.TB) []string {
	t.Helper()
	switch impl := os.Getenv("INDEX_IMPL"); impl {
	case "", "all":
		return []string{"gomap", "hotring"}
	case "gomap", "hotring":
		return []string{impl}
	default:
		t.Fatalf("INDEX_IMPL must be all, gomap or hotring: %q", impl)
		return nil
	}
}

func indexExperimentInt(t testing.TB, key string, fallback int) int {
	t.Helper()
	value := os.Getenv(key)
	if value == "" {
		return fallback
	}
	n, err := strconv.Atoi(value)
	if err != nil || n <= 0 {
		t.Fatalf("%s must be a positive integer: %q", key, value)
	}
	return n
}

func BenchmarkSubscriptionIndex(b *testing.B) {
	buckets := indexExperimentInt(b, "INDEX_BUCKETS", 32)
	for _, rooms := range []int{1000, 100000} {
		for _, skew := range []float64{0.8, 1.0, 1.2} {
			for _, writes := range []int{1, 10} {
				plan := makeIndexPlan(rooms, 100000, writes, 100000, skew, 17)
				for _, impl := range indexExperimentImpls(b) {
					name := fmt.Sprintf("impl=%s/rooms=%d/zipf=%.1f/rw=%d-%d/buckets=%d/seed=17", impl, rooms, skew, 100-writes, writes, buckets)
					b.Run(name, func(b *testing.B) {
						f := makeIndexFixture(rooms)
						idx, err := NewSubscriptionIndex(impl, buckets)
						if err != nil {
							b.Fatal(err)
						}
						f.populate(idx)
						for _, op := range plan.ops[:20000] {
							f.apply(idx, op)
						}
						b.ReportAllocs()
						n, observed := 0, 0
						// B.Loop 只建表一次，避免校准次数放大 100k/32 桶初始化成本。
						for b.Loop() {
							observed += f.apply(idx, plan.ops[n])
							n++
							if n == len(plan.ops) {
								n = 0
							}
						}
						runtime.KeepAlive(observed)
					})
				}
			}
		}
	}
}

func TestIndexExperimentPlan(t *testing.T) {
	for _, skew := range []float64{0.8, 1, 1.2} {
		p := makeIndexPlan(1000, 20000, 10, 10000, skew, 17)
		if p.hash != makeIndexPlan(1000, 20000, 10, 10000, skew, 17).hash {
			t.Fatal("plan not deterministic")
		}
		writes := 0
		for _, op := range p.ops {
			if op.room < 0 || op.room >= 1000 {
				t.Fatal("room out of range")
			}
			if op.write {
				writes++
			}
		}
		if writes != 2000 || p.ranks[0][0] == p.ranks[1][0] {
			t.Fatalf("writes=%d, drift did not preserve workload contract", writes)
		}
	}
}
