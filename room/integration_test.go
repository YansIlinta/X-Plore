package room

import (
	"reflect"
	"testing"
	"time"

	"github.com/YansIlinta/X-Plore/api"
	"github.com/YansIlinta/X-Plore/fanout"
	"github.com/YansIlinta/X-Plore/internal/raft"
)

func processAppend(id string, epoch uint64) api.AppendRequest {
	body := []byte("弹幕-" + id)
	return api.AppendRequest{
		Key:          api.BusinessKey{Room: "room", UID: "uid", Scope: "scope", ClientMsgID: id},
		OriginalBody: body, Body: body, OwnerEpoch: epoch,
	}
}

func processPlan(id string, previous uint64) fanout.CandidatePlan {
	return fanout.CandidatePlan{
		PlanID: id, BaseViewEpoch: previous, MembershipRevision: 1,
		Snapshot:      fanout.TargetSnapshot{MembershipRevision: 1, Targets: []fanout.Target{{EdgeID: "edge", EdgeBoot: "boot", Lane: 0}}},
		Arcs:          []fanout.Arc{{ArcID: "arc", Start: 0, Length: 1, WorkerID: "relay", WorkerBoot: "relay-boot"}},
		WorkerBootIDs: []string{"relay-boot"},
	}
}

func processAssertAccepted(t *testing.T, got, want *api.AcceptResult) {
	t.Helper()
	if got == nil || got.Code != api.CodeAccepted || got.Event == nil {
		t.Fatalf("missing ACK_ACCEPTED event: %+v", got)
	}
	if want != nil && !reflect.DeepEqual(got, want) {
		t.Fatalf("original key changed result: got=%+v want=%+v", got.Event, want.Event)
	}
}

func processWaitApplied(t *testing.T, nodes []*roomProcess, index uint64, expected []*api.Event) {
	t.Helper()
	for _, p := range nodes {
		deadline := time.Now().Add(10 * time.Second)
		for {
			reply, err := p.request("/inspect", roomProcessRequest{})
			if err == nil && reply.Index >= index {
				if !reflect.DeepEqual(reply.Events, expected) {
					t.Fatalf("node %s canonical prefix differs: got=%+v want=%+v", p.config.ID, reply.Events, expected)
				}
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("node %s applied=%d want>=%d err=%v", p.config.ID, reply.Index, index, err)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
}

func TestRoomProcessDurabilityViewsAndDirectedFailure(t *testing.T) {
	nodes, proxies := newRoomProcessCluster(t)
	leader := roomProcessLeader(t, nodes, "")
	leader.must(t, "/scope", roomProcessRequest{})
	lease := leader.must(t, "/acquire", roomProcessRequest{Owner: "owner-a", RequestID: "owner-a-1"}).Lease
	view1 := leader.must(t, "/install", roomProcessRequest{Plan: processPlan("plan-1", 0)}).View.View
	request := roomProcessRequest{Owner: "owner-a", Append: processAppend("ack-lost", lease.Epoch)}
	if reply, err := leader.request("/accept-drop", request); err == nil {
		t.Fatalf("intentionally dropped response unexpectedly succeeded: %+v", reply)
	}
	first := leader.must(t, "/get", request).Accepted
	processAssertAccepted(t, first, nil)
	if first.Event.Seq != 1 || first.Event.PrevSeq != 0 || first.Event.AcceptViewEpoch != view1.ViewEpoch {
		t.Fatalf("first event=%+v view=%+v", first.Event, view1)
	}
	for i := 0; i < 10; i++ {
		processAssertAccepted(t, leader.must(t, "/accept", request).Accepted, first)
	}
	conflict := request
	conflict.Append.OriginalBody = []byte("同 key 不同原文")
	conflict.Append.Body = conflict.Append.OriginalBody
	if reply, err := leader.request("/accept", conflict); err == nil || reply.Code != api.CodeConflict {
		t.Fatalf("different original must conflict: code=%s err=%v", reply.Code, err)
	}

	view2 := leader.must(t, "/install", roomProcessRequest{Expected: view1.ViewEpoch, Plan: processPlan("plan-2", view1.ViewEpoch)}).View.View
	secondRequest := roomProcessRequest{Owner: "owner-a", Append: processAppend("new-view", lease.Epoch)}
	second := leader.must(t, "/accept", secondRequest).Accepted
	processAssertAccepted(t, second, nil)
	if view2.BoundarySeq != first.Event.Seq || first.Event.AcceptedIndex >= view2.InstallIndex || view2.InstallIndex >= second.Event.AcceptedIndex || second.Event.AcceptViewEpoch != view2.ViewEpoch || second.Event.PrevSeq != first.Event.Seq {
		t.Fatalf("InstallView/Accept order: first=%+v view2=%+v second=%+v", first.Event, view2, second.Event)
	}
	retired := roomProcessRequest{PlanID: view1.PlanID, Targets: []RetiredTarget{{Target: view1.Plan.Snapshot.Targets[0], Stopped: true}}}
	retireIndex := leader.must(t, "/retire", retired).Index
	oldView := leader.must(t, "/view", roomProcessRequest{PlanID: view1.PlanID}).View
	if !oldView.Retired || !reflect.DeepEqual(oldView.View, view1) {
		t.Fatalf("retired view=%+v want=%+v", oldView, view1)
	}
	view3 := leader.must(t, "/install", roomProcessRequest{Expected: view2.ViewEpoch, Plan: processPlan("plan-3", view2.ViewEpoch)}).View.View
	if retireIndex <= second.Event.AcceptedIndex || retireIndex >= view3.InstallIndex {
		t.Fatalf("RetireView outside shared log order: second=%d retire=%d install3=%d", second.Event.AcceptedIndex, retireIndex, view3.InstallIndex)
	}
	t.Logf("ACK response dropped after apply; original-key retries=10 unique=1; InstallView index=%d between Accept indexes=%d,%d; old view retired", view2.InstallIndex, first.Event.AcceptedIndex, second.Event.AcceptedIndex)

	// 仅阻断旧主发出的连接；另两个成员仍双向互通并组成多数。
	oldLeader := leader
	for _, proxy := range proxies[oldLeader.config.ID] {
		proxy.block(true)
	}
	leader = roomProcessLeader(t, nodes, oldLeader.config.ID)
	processAssertAccepted(t, leader.must(t, "/accept", request).Accepted, first)
	if reply, err := oldLeader.request("/barrier", roomProcessRequest{}); err == nil {
		t.Fatalf("isolated old leader returned a successful Barrier: %+v", reply)
	}
	minorityRequest := roomProcessRequest{Owner: "owner-a", Append: processAppend("minority", lease.Epoch)}
	if reply, err := oldLeader.request("/accept", minorityRequest); err == nil {
		t.Fatalf("isolated old leader returned ACK: %+v", reply)
	}
	for tick := uint64(0); tick < 12; tick++ {
		leader.must(t, "/tick", roomProcessRequest{Expected: tick})
	}
	nextLease := leader.must(t, "/acquire", roomProcessRequest{Owner: "owner-b", RequestID: "owner-b-1"}).Lease
	thirdRequest := roomProcessRequest{Owner: "owner-b", Append: processAppend("takeover", nextLease.Epoch)}
	third := leader.must(t, "/accept", thirdRequest).Accepted
	processAssertAccepted(t, third, nil)
	if third.Event.Seq != 1001 || third.Event.PrevSeq != second.Event.Seq || third.Event.OwnerEpoch != lease.Epoch+1 || third.Event.AcceptViewEpoch != view3.ViewEpoch || second.Event.AcceptedIndex >= view3.InstallIndex || view3.InstallIndex >= third.Event.AcceptedIndex {
		t.Fatalf("owner takeover lost seq gap/prev/view: %+v", third.Event)
	}
	processAssertAccepted(t, leader.must(t, "/accept", request).Accepted, first)
	for _, proxy := range proxies[oldLeader.config.ID] {
		proxy.block(false)
	}
	index := leader.must(t, "/barrier", roomProcessRequest{}).Index
	expected := []*api.Event{first.Event, second.Event, third.Event}
	processWaitApplied(t, nodes, index, expected)
	t.Logf("directed outgoing partition old=%s majority=%s: minority ACK/Barrier rejected; seq=1001 prev=%d; three durable replicas agree", oldLeader.config.ID, leader.config.ID, third.Event.PrevSeq)

	// 任意真正的 kill 后必须从磁盘恢复；不能用仍运行副本的本地缓存冒充重启。
	killed := leader
	killed.kill(t)
	leader = roomProcessLeader(t, nodes, killed.config.ID)
	processAssertAccepted(t, leader.must(t, "/accept", request).Accepted, first)
	killed.start(t)
	index = leader.must(t, "/barrier", roomProcessRequest{}).Index
	processWaitApplied(t, nodes, index, expected)

	// 三个成员都压缩成功，然后同时杀掉全部进程，以空 bbolt 路径重建。
	// 此证据覆盖进程崩溃；未 fsync 数据丢失由 raft 的存储故障模型另测。
	for _, p := range nodes {
		snapshot := p.must(t, "/snapshot", roomProcessRequest{}).Index
		if snapshot < third.Event.AcceptedIndex {
			t.Fatalf("node %s snapshot=%d before accepted=%d", p.config.ID, snapshot, third.Event.AcceptedIndex)
		}
	}
	for _, p := range nodes {
		p.kill(t)
		storage, err := raft.OpenStorage(p.config.WAL)
		if err != nil {
			t.Fatal(err)
		}
		snapshot := storage.RecoverSnapshot()
		_, entries := storage.Recover()
		if err := storage.Close(); err != nil {
			t.Fatal(err)
		}
		if snapshot.Index < third.Event.AcceptedIndex || (len(entries) != 0 && entries[0].Index <= snapshot.Index) {
			t.Fatalf("node %s snapshot/WAL prefix not compacted: snapshot=%d entries=%v", p.config.ID, snapshot.Index, entries)
		}
		p.config.DB += ".rebuilt"
	}
	for _, p := range nodes {
		p.start(t)
	}
	leader = roomProcessLeader(t, nodes, "")
	for _, pair := range []struct {
		request roomProcessRequest
		result  *api.AcceptResult
	}{{request, first}, {secondRequest, second}, {thirdRequest, third}} {
		processAssertAccepted(t, leader.must(t, "/accept", pair.request).Accepted, pair.result)
	}
	if reply, err := leader.request("/accept", conflict); err == nil || reply.Code != api.CodeConflict {
		t.Fatalf("restored conflict code=%s err=%v", reply.Code, err)
	}
	restoredOld := leader.must(t, "/view", roomProcessRequest{PlanID: view1.PlanID}).View
	restoredPrevious := leader.must(t, "/view", roomProcessRequest{PlanID: view2.PlanID}).View
	restoredCurrent := leader.must(t, "/view", roomProcessRequest{PlanID: view3.PlanID}).View
	if !reflect.DeepEqual(restoredOld, oldView) || restoredPrevious.Retired || !reflect.DeepEqual(restoredPrevious.View, view2) || restoredCurrent.Retired || !reflect.DeepEqual(restoredCurrent.View, view3) {
		t.Fatalf("restored views: old=%+v previous=%+v current=%+v", restoredOld, restoredPrevious, restoredCurrent)
	}
	restoredRoom := leader.must(t, "/room", roomProcessRequest{}).Room
	if restoredRoom.CurrentView == nil || restoredRoom.PreviousView == nil || !reflect.DeepEqual(*restoredRoom.CurrentView, view3) || !reflect.DeepEqual(*restoredRoom.PreviousView, view2) || restoredRoom.LastAcceptedSeq != 1001 {
		t.Fatalf("restored active view/previous view/seq state=%+v", restoredRoom)
	}
	index = leader.must(t, "/barrier", roomProcessRequest{}).Index
	processWaitApplied(t, nodes, index, expected)
	t.Log("trace=ack-loss,duplicate,conflict,install-view,retire-view,directed-partition,takeover,kill,restart,snapshot,kill-all,empty-FSM-restore; seeds=49,50,51; accepted-events=3; dedupe retries=16 (ACK-lost key=14, other keys=2); all 3 OS processes restored views/dedupe/seq-gap from compacted WAL+snapshot")
}
