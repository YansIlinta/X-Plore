// Package fanout 定义纯规划及可丢失实时传输；不具有业务接纳权。
package fanout

// Target 必须包含 boot，重启实例不能继承旧进程的订阅身份。
type Target struct {
	EdgeID, EdgeBoot string
	Lane             uint32
}
type TargetSnapshot struct {
	MembershipRevision uint64
	Targets            []Target
}

// Arc 从 Start 起包含 Length 个环上目标；Length 避免整环首尾相等歧义。
type Arc struct {
	ArcID                string
	Start, Length        uint32
	WorkerID, WorkerBoot string
}
type CandidatePlan struct {
	PlanID                            string
	BaseViewEpoch, MembershipRevision uint64
	HeadIndex                         uint32
	Arcs                              []Arc
	WorkerBootIDs                     []string
	CostEstimate                      float64
	Snapshot                          TargetSnapshot
}
type CommittedView struct {
	ViewEpoch, InstallIndex, BoundarySeq uint64
	PlanID                               string
	Plan                                 CandidatePlan
}
type PreviousView = CommittedView
type TargetHeat struct {
	Target                               Target
	CPUSeconds                           float64
	WireBytes, Batches, Subscribers      uint64
	QueueWaitSeconds, FastEWMA, SlowEWMA float64
}
type Heat struct {
	Targets         []TargetHeat
	InflowPerSecond float64
	WindowEnd       int64
	Samples         uint64
}
type Budget struct {
	MaxTargets, MaxArcs    uint32
	RootBytes, WorkerBytes uint64
	WorkerCPUSeconds       float64
	WorkerBootIDs          []string
}

// Planner 只产生建议；完整覆盖、资源预约及 InstallView 共识由调用方独立验证。
type Planner interface {
	Plan(TargetSnapshot, Heat, PreviousView, Budget) (CandidatePlan, error)
}

// MemoryPlanner 返回测试预置结果，不实现 fixed_hash 或 SFAR，不提交 view。
type MemoryPlanner struct {
	Candidate CandidatePlan
	Err       error
}

func (m *MemoryPlanner) Plan(_ TargetSnapshot, _ Heat, _ PreviousView, _ Budget) (CandidatePlan, error) {
	p := m.Candidate
	p.Arcs = append([]Arc(nil), p.Arcs...)
	p.WorkerBootIDs = append([]string(nil), p.WorkerBootIDs...)
	p.Snapshot.Targets = append([]Target(nil), p.Snapshot.Targets...)
	return p, m.Err
}

var _ Planner = (*MemoryPlanner)(nil)
