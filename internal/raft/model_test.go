package raft

import (
	"fmt"
	"math/rand"
	"os"
	"reflect"
	"strconv"
	"testing"
)

// 默认执行 8 seed × 200 故障操作，随后单独执行恢复收敛阶段。
// RAFT_MODEL_SEEDS/RAFT_MODEL_STEPS 用于先小规模检查；RAFT_MODEL_START 复现失败 seed。
func TestDeterministicModel(t *testing.T) {
	count := modelSetting(t, "RAFT_MODEL_SEEDS", 8)
	steps := modelSetting(t, "RAFT_MODEL_STEPS", 200)
	start := modelSetting(t, "RAFT_MODEL_START", 1)
	t.Logf("deterministic seeds=%d..%d fault_operations_per_seed=%d; healing <=200 rounds", start, start+count-1, steps)
	for seed := start; seed < start+count; seed++ {
		t.Run(strconv.Itoa(seed), func(t *testing.T) { runModel(t, int64(seed), steps) })
	}
}
func modelSetting(t *testing.T, key string, fallback int) int {
	t.Helper()
	value := os.Getenv(key)
	if value == "" {
		return fallback
	}
	n, err := strconv.Atoi(value)
	if err != nil || n < 1 {
		t.Fatalf("invalid %s=%q", key, value)
	}
	return n
}

type modelDisk struct {
	hs      HardState
	entries []Entry
	applied uint64
}
type simulator struct {
	t             *testing.T
	rng           *rand.Rand
	seed          int64
	nodes         map[string]*Node
	disks         map[string]*modelDisk
	ids           []string
	queue         []Message
	isolated      string
	leaders       map[uint64]string
	committed     map[uint64]Entry
	applied       map[string][]Entry
	trace         []string
	operation     int
	paused        map[string]bool
	beforePersist func(string, Ready) bool
	afterApply    func(string, Entry)
	beforeRestart func(string)
}

func (s *simulator) fail(format string, args ...any) {
	s.t.Helper()
	s.t.Fatalf("seed=%d operation=%d: %s\nrecent history: %v", s.seed, s.operation, fmt.Sprintf(format, args...), s.trace)
}
func (s *simulator) record(format string, args ...any) {
	if len(s.trace) == 40 {
		copy(s.trace, s.trace[1:])
		s.trace = s.trace[:39]
	}
	s.trace = append(s.trace, fmt.Sprintf(format, args...))
}
func (s *simulator) check() {
	for _, id := range s.ids {
		n := s.nodes[id]
		if n.role == Leader {
			if leader, ok := s.leaders[n.hs.Term]; ok && leader != id {
				s.fail("two leaders in term %d: %s and %s", n.hs.Term, leader, id)
			}
			s.leaders[n.hs.Term] = id
		}
		for i := uint64(1); i <= n.hs.Commit; i++ {
			e := n.log.entries[i-1]
			if old, ok := s.committed[i]; ok && !reflect.DeepEqual(old, e) {
				s.fail("committed prefix changed at %d", i)
			}
			s.committed[i] = cloneEntries([]Entry{e})[0]
		}
		if n.applied != uint64(len(s.applied[id])) || n.applied > n.hs.Commit {
			s.fail("application watermark mismatch at %s", id)
		}
		for i, e := range s.applied[id] {
			if !reflect.DeepEqual(e, n.log.entries[i]) {
				s.fail("applied prefix changed at %s/%d", id, i+1)
			}
		}
	}
}
func (s *simulator) drain(id string) {
	n := s.nodes[id]
	r := n.Ready()
	if r.ID != 0 {
		if s.beforePersist != nil && !s.beforePersist(id, r) {
			return
		}
		d := s.disks[id]
		if r.TruncateFrom != 0 {
			d.entries = append(d.entries[:r.TruncateFrom-1], cloneEntries(r.Entries)...)
		}
		if r.HardState != nil {
			d.hs = *r.HardState
		}
		// 模型中的“磁盘”只是内存副本；此处验证先持久化再发送/应用的协议。
		s.queue = append(s.queue, r.Messages...)
		for _, e := range r.CommittedEntries {
			if e.Index != uint64(len(s.applied[id]))+1 {
				s.fail("non-monotonic apply %s: %d", id, e.Index)
			}
			s.applied[id] = append(s.applied[id], cloneEntries([]Entry{e})[0])
			d.applied = e.Index
			if s.afterApply != nil {
				s.afterApply(id, e)
			}
		}
		if err := n.Advance(r.ID); err != nil {
			s.fail("advance: %v", err)
		}
	}
	s.check()
}
func (s *simulator) deliver(index int, drop, duplicate bool) {
	m := s.queue[index]
	s.queue[index] = s.queue[len(s.queue)-1]
	s.queue = s.queue[:len(s.queue)-1]
	s.record("deliver %s->%s kind=%d term=%d rpc=%d drop=%v dup=%v", m.From, m.To, m.Type, m.Term, m.RequestID, drop, duplicate)
	if s.paused[m.To] || drop || s.isolated != "" && (m.From == s.isolated || m.To == s.isolated) {
		return
	}
	if duplicate {
		s.queue = append(s.queue, m)
	}
	if err := s.nodes[m.To].Step(m); err != nil {
		s.fail("step: %v", err)
	}
	s.drain(m.To)
}
func (s *simulator) tick(id string) {
	if s.paused[id] {
		return
	}
	s.record("tick %s", id)
	if err := s.nodes[id].Tick(); err != nil {
		s.fail("tick: %v", err)
	}
	s.drain(id)
}
func (s *simulator) propose(id string) {
	s.record("propose %s", id)
	_, err := s.nodes[id].Propose(EntryCommand, []byte(fmt.Sprintf("seed=%d/op=%d", s.seed, s.operation)), "")
	if err != nil && err != ErrNotLeader {
		s.fail("propose: %v", err)
	}
	s.drain(id)
}
func (s *simulator) restart(id string) {
	if s.beforeRestart != nil {
		s.beforeRestart(id)
	}
	s.record("restart %s", id)
	d := s.disks[id]
	n, err := New(Config{ID: id, Peers: s.ids, ElectionTick: 6, HeartbeatTick: 1, Seed: s.rng.Int63()}, d.hs, d.entries, d.applied)
	if err != nil {
		s.fail("restart: %v", err)
	}
	s.nodes[id] = n
	s.drain(id)
}
func runModel(t *testing.T, seed int64, steps int) {
	s := &simulator{t: t, seed: seed, rng: rand.New(rand.NewSource(seed)), ids: []string{"a", "b", "c"}, nodes: map[string]*Node{}, disks: map[string]*modelDisk{}, leaders: map[uint64]string{}, committed: map[uint64]Entry{}, applied: map[string][]Entry{}}
	for _, id := range s.ids {
		s.disks[id] = &modelDisk{}
		n, err := New(Config{ID: id, Peers: s.ids, ElectionTick: 6, HeartbeatTick: 1, Seed: s.rng.Int63()}, HardState{}, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		s.nodes[id] = n
	}
	s.check()
	for op := 0; op < steps; op++ {
		s.operation = op
		id := s.ids[s.rng.Intn(3)]
		switch choice := s.rng.Intn(10); {
		case choice < 4:
			s.tick(id)
		case choice < 7:
			if len(s.queue) > 0 {
				s.deliver(s.rng.Intn(len(s.queue)), s.rng.Intn(5) == 0, s.rng.Intn(5) == 0)
			} else {
				s.tick(id)
			}
		case choice == 7:
			s.propose(id)
		case choice == 8:
			s.isolated = ""
			if s.rng.Intn(2) == 0 {
				s.isolated = id
			}
			s.record("partition %s", s.isolated)
		case choice == 9:
			s.restart(id)
		}
	}
	// 有限恢复阶段必须实际提交新命令并让全部副本收敛，不能把超时当通过。
	s.isolated = ""
	var target uint64
	for round := 0; round < 200; round++ {
		s.operation = steps + round
		for _, id := range s.ids {
			s.tick(id)
		}
		for delivered := 0; len(s.queue) > 0; delivered++ {
			if delivered > 10000 {
				s.fail("healing delivery budget exhausted")
			}
			s.deliver(0, false, false)
		}
		if target == 0 {
			for _, id := range s.ids {
				if s.nodes[id].role == Leader {
					s.propose(id)
					target = s.nodes[id].log.last()
					break
				}
			}
		}
		if target != 0 {
			converged := true
			for _, id := range s.ids {
				if s.nodes[id].applied < target || !reflect.DeepEqual(s.nodes[id].log.entries, s.nodes["a"].log.entries) {
					converged = false
				}
			}
			if converged {
				if s.nodes["a"].log.entries[target-1].Type != EntryCommand {
					s.fail("healing did not commit command")
				}
				return
			}
		}
	}
	s.fail("healing failed to converge with an actual command commit")
}
