package room

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"

	"github.com/YansIlinta/X-Plore/api"
	"github.com/YansIlinta/X-Plore/fanout"
	bolt "go.etcd.io/bbolt"
)

// 复制状态机只验证提交的覆盖关系，不重算热度或浮点成本。
func validatePlan(expected uint64, p fanout.CandidatePlan) error {
	if p.PlanID == "" || p.BaseViewEpoch != expected || p.MembershipRevision != p.Snapshot.MembershipRevision {
		return fmt.Errorf("plan identity or revision mismatch")
	}
	n := len(p.Snapshot.Targets)
	if n > MaxViewTargets || len(p.Arcs) > MaxViewArcs {
		return fmt.Errorf("plan exceeds R01 target/arc capacity")
	}
	data, err := json.Marshal(p)
	if err != nil {
		return err
	}
	if len(data) > MaxViewBytes {
		return fmt.Errorf("plan exceeds R01 byte capacity")
	}
	if n == 0 {
		if p.HeadIndex != 0 || len(p.Arcs) != 0 {
			return fmt.Errorf("empty plan must have no arcs")
		}
	} else if p.HeadIndex >= uint32(n) {
		return fmt.Errorf("head outside target ring")
	}
	seen := make(map[fanout.Target]bool, n)
	for _, t := range p.Snapshot.Targets {
		if t.EdgeID == "" || t.EdgeBoot == "" || seen[t] {
			return fmt.Errorf("target missing identity or duplicated")
		}
		seen[t] = true
	}
	workers := make(map[string]bool, len(p.WorkerBootIDs))
	for _, boot := range p.WorkerBootIDs {
		if boot == "" || workers[boot] {
			return fmt.Errorf("worker boot missing or duplicated")
		}
		workers[boot] = true
	}
	covered := make([]bool, n)
	arcs := make(map[string]bool, len(p.Arcs))
	for _, arc := range p.Arcs {
		if arc.ArcID == "" || arcs[arc.ArcID] || arc.WorkerID == "" || !workers[arc.WorkerBoot] {
			return fmt.Errorf("arc identity or worker missing")
		}
		arcs[arc.ArcID] = true
		if arc.Start >= uint32(n) || arc.Length == 0 || arc.Length > uint32(n) {
			return fmt.Errorf("arc outside target ring")
		}
		for step := uint32(0); step < arc.Length; step++ {
			pos := (arc.Start + step) % uint32(n)
			if covered[pos] {
				return fmt.Errorf("overlapping arcs")
			}
			covered[pos] = true
		}
	}
	for _, ok := range covered {
		if !ok {
			return fmt.Errorf("uncovered target")
		}
	}
	return nil
}

func applyInstallView(tx *bolt.Tx, index uint64, cmd Command) (ApplyResult, error) {
	if cmd.Room == "" || cmd.Plan == nil {
		return fail(api.CodeUnavailable, "room and complete plan required", 0), nil
	}
	key := tuple(cmd.Room, cmd.Plan.PlanID)
	var old ViewRecord
	err := read(tx, viewsBucket, key, &old)
	if err == nil {
		oldData, _ := json.Marshal(old.View.Plan)
		newData, err := json.Marshal(cmd.Plan)
		if err != nil {
			return ApplyResult{}, err
		}
		if cmd.ExpectedView != old.View.Plan.BaseViewEpoch || !bytes.Equal(oldData, newData) {
			return fail(api.CodeConflict, "plan ID reused with different plan", 0), nil
		}
		return ApplyResult{View: &old.View}, nil
	}
	if !errors.Is(err, ErrNotFound) {
		return ApplyResult{}, err
	}
	if err := validatePlan(cmd.ExpectedView, *cmd.Plan); err != nil {
		return fail(api.CodeUnavailable, err.Error(), 0), nil
	}
	room, err := roomState(tx, cmd.Room)
	if err != nil {
		return ApplyResult{}, err
	}
	current := uint64(0)
	if room.CurrentView != nil {
		current = room.CurrentView.ViewEpoch
	}
	if current != cmd.ExpectedView {
		return fail(api.CodeViewChanged, "expected view differs", 0), nil
	}
	if room.PreviousView != nil {
		return fail(api.CodeBusy, "previous view must retire before another install", 0), nil
	}
	if current == math.MaxUint64 {
		return fail(api.CodeBusy, "view epoch exhausted", 0), nil
	}
	view := fanout.CommittedView{ViewEpoch: current + 1, InstallIndex: index, BoundarySeq: room.LastAcceptedSeq, PlanID: cmd.Plan.PlanID, Plan: *cmd.Plan}
	room.PreviousView = room.CurrentView
	room.CurrentView = &view
	if err := put(tx, viewsBucket, key, ViewRecord{View: view}); err != nil {
		return ApplyResult{}, err
	}
	return ApplyResult{View: &view}, put(tx, roomsBucket, []byte(cmd.Room), room)
}
func applyRetireView(tx *bolt.Tx, cmd Command) (ApplyResult, error) {
	var record ViewRecord
	if err := read(tx, viewsBucket, tuple(cmd.Room, cmd.PlanID), &record); errors.Is(err, ErrNotFound) {
		return fail(api.CodeUnavailable, "unknown view plan", 0), nil
	} else if err != nil {
		return ApplyResult{}, err
	}
	if record.Retired {
		return ApplyResult{}, nil
	}
	room, err := roomState(tx, cmd.Room)
	if err != nil {
		return ApplyResult{}, err
	}
	if room.CurrentView != nil && room.CurrentView.PlanID == cmd.PlanID {
		return fail(api.CodeBusy, "cannot retire current view", 0), nil
	}
	targets := make(map[fanout.Target]bool, len(cmd.RetiredTargets))
	for _, r := range cmd.RetiredTargets {
		if targets[r.Target] || !(r.Stopped || r.ReplayEstablished) {
			return fail(api.CodeUnavailable, "target requires stopped or replay evidence", 0), nil
		}
		targets[r.Target] = true
	}
	if len(targets) != len(record.View.Plan.Snapshot.Targets) {
		return fail(api.CodeUnavailable, "retirement evidence must cover old view targets", 0), nil
	}
	for _, target := range record.View.Plan.Snapshot.Targets {
		if !targets[target] {
			return fail(api.CodeUnavailable, "retirement missing old view target", 0), nil
		}
	}
	record.Retired = true
	record.RetiredTargets = cmd.RetiredTargets
	if err := put(tx, viewsBucket, tuple(cmd.Room, cmd.PlanID), record); err != nil {
		return ApplyResult{}, err
	}
	if room.PreviousView != nil && room.PreviousView.PlanID == cmd.PlanID {
		room.PreviousView = nil
	}
	// 退休只解除传输代；events/dedupe/outbox 继续保留。
	return ApplyResult{}, put(tx, roomsBucket, []byte(cmd.Room), room)
}
func (f *FSM) ViewStatus(room, planID string) (ViewRecord, error) {
	var record ViewRecord
	err := f.db.View(func(tx *bolt.Tx) error { return read(tx, viewsBucket, tuple(room, planID), &record) })
	return record, err
}
