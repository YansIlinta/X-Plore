package fanout

import (
	"reflect"
	"testing"
)

func TestFixedPlannerStableRingAndManualShards(t *testing.T) {
	p := FixedPlanner{Workers: []Worker{{ID: "direct", Boot: "boot"}}, Shards: 2}
	snapshot := TargetSnapshot{MembershipRevision: 8, Targets: []Target{{"e3", "b3", 1}, {"e1", "b1", 0}, {"e2", "b2", 0}, {"e1", "b1", 1}}}
	first, err := p.Plan(snapshot, Heat{}, PreviousView{}, Budget{})
	if err != nil {
		t.Fatal(err)
	}
	snapshot.Targets[0], snapshot.Targets[2] = snapshot.Targets[2], snapshot.Targets[0]
	second, err := p.Plan(snapshot, Heat{InflowPerSecond: 1e6}, PreviousView{}, Budget{})
	if err != nil || !reflect.DeepEqual(first, second) {
		t.Fatalf("unstable plan: %+v %+v %v", first, second, err)
	}
	covered := make([]int, len(snapshot.Targets))
	for _, arc := range first.Arcs {
		for i := uint32(0); i < arc.Length; i++ {
			covered[(arc.Start+i)%uint32(len(covered))]++
		}
	}
	for _, n := range covered {
		if n != 1 {
			t.Fatalf("bad arc coverage=%v", covered)
		}
	}
	p.Shards = 1
	manual, err := p.Plan(snapshot, Heat{}, PreviousView{ViewEpoch: 1}, Budget{})
	if err != nil || len(manual.Arcs) != 1 || manual.BaseViewEpoch != 1 || manual.PlanID == first.PlanID {
		t.Fatalf("manual=%+v err=%v", manual, err)
	}
	if _, err := p.Plan(snapshot, Heat{}, PreviousView{}, Budget{MaxTargets: 1}); err == nil {
		t.Fatal("ignored target capacity")
	}
	snapshot.Targets = append(snapshot.Targets, snapshot.Targets[0])
	if _, err := p.Plan(snapshot, Heat{}, PreviousView{}, Budget{}); err == nil {
		t.Fatal("duplicate target accepted")
	}
}
