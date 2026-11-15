package fanout

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"sort"

	"github.com/YansIlinta/X-Plore/api"
)

type Worker struct{ ID, Boot string }

// FixedPlanner 仅按稳定目标环等分；热度不改变布局，调整Shards需手动提交view。
type FixedPlanner struct {
	Workers []Worker
	Shards  int
}

func (p FixedPlanner) Plan(snapshot TargetSnapshot, _ Heat, previous PreviousView, budget Budget) (CandidatePlan, error) {
	if len(snapshot.Targets) > 4096 || (budget.MaxTargets != 0 && len(snapshot.Targets) > int(budget.MaxTargets)) {
		return CandidatePlan{}, transportError(api.CodeBusy, "target capacity exceeded")
	}
	targets := append([]Target(nil), snapshot.Targets...)
	keys := make(map[Target][32]byte, len(targets))
	for _, target := range targets {
		if _, exists := keys[target]; exists || target.EdgeID == "" || target.EdgeBoot == "" {
			return CandidatePlan{}, transportError(api.CodeInvalidConfig, "invalid or duplicate target")
		}
		data, _ := json.Marshal(target)
		keys[target] = sha256.Sum256(data)
	}
	sort.Slice(targets, func(i, j int) bool {
		a, b := keys[targets[i]], keys[targets[j]]
		for k := range a {
			if a[k] != b[k] {
				return a[k] < b[k]
			}
		}
		if targets[i].EdgeID != targets[j].EdgeID {
			return targets[i].EdgeID < targets[j].EdgeID
		}
		if targets[i].EdgeBoot != targets[j].EdgeBoot {
			return targets[i].EdgeBoot < targets[j].EdgeBoot
		}
		return targets[i].Lane < targets[j].Lane
	})
	plan := CandidatePlan{BaseViewEpoch: previous.ViewEpoch, MembershipRevision: snapshot.MembershipRevision,
		Snapshot: TargetSnapshot{MembershipRevision: snapshot.MembershipRevision, Targets: targets}}
	if len(targets) != 0 {
		shards := p.Shards
		if shards == 0 {
			shards = 1
		}
		if shards < 1 || shards > 32 || shards > len(targets) || len(p.Workers) == 0 || (budget.MaxArcs != 0 && shards > int(budget.MaxArcs)) {
			return CandidatePlan{}, transportError(api.CodeInvalidConfig, "invalid fixed shard/worker configuration")
		}
		boots := make(map[string]bool)
		for _, worker := range p.Workers {
			if worker.ID == "" || worker.Boot == "" || boots[worker.Boot] {
				return CandidatePlan{}, transportError(api.CodeInvalidConfig, "invalid or duplicate worker boot")
			}
			boots[worker.Boot] = true
		}
		used := make(map[string]bool)
		for i := 0; i < shards; i++ {
			worker := p.Workers[i%len(p.Workers)]
			start, end := i*len(targets)/shards, (i+1)*len(targets)/shards
			plan.Arcs = append(plan.Arcs, Arc{ArcID: fmt.Sprintf("fixed-%d", i), Start: uint32(start), Length: uint32(end - start), WorkerID: worker.ID, WorkerBoot: worker.Boot})
			if !used[worker.Boot] {
				plan.WorkerBootIDs = append(plan.WorkerBootIDs, worker.Boot)
				used[worker.Boot] = true
			}
		}
	}
	data, _ := json.Marshal(plan)
	plan.PlanID = fmt.Sprintf("fixed-%x", sha256.Sum256(data))
	return plan, nil
}

var _ Planner = FixedPlanner{}
