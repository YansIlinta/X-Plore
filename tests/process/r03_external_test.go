package process

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"reflect"
	"testing"
	"time"

	"github.com/YansIlinta/X-Plore/api"
	"github.com/YansIlinta/X-Plore/archive"
	"github.com/YansIlinta/X-Plore/client"
	"github.com/YansIlinta/X-Plore/fanout"
	"github.com/YansIlinta/X-Plore/internal/lab"
)

// 必须先启动六个daemon及真实Kafka/SQL/Redis；不能把该测试当工装通过。
func TestR03ExternalStack(t *testing.T) {
	if os.Getenv("XPLORE_R03_EXTERNAL") != "1" {
		t.Skip("NOT_RUN: requires isolated 16GiB external R03 stack")
	}
	backend := lab.NewBackend([]string{"http://127.0.0.1:18201", "http://127.0.0.1:18202", "http://127.0.0.1:18203"})
	roomID := fmt.Sprintf("r03-%d", time.Now().UnixNano())
	mustCall(t, backend, "/scope", lab.Request{UID: "demo", Scope: "r03", Expires: 100000, RequestID: "r03-scope"})
	planner := fanout.FixedPlanner{Workers: []fanout.Worker{{ID: "direct", Boot: "r03"}}, Shards: 1}
	plan, err := planner.Plan(fanout.TargetSnapshot{MembershipRevision: 1, Targets: []fanout.Target{{EdgeID: "edge-1", EdgeBoot: "r03-1"}, {EdgeID: "edge-2", EdgeBoot: "r03-2"}}}, fanout.Heat{}, fanout.PreviousView{}, fanout.Budget{})
	if err != nil {
		t.Fatal(err)
	}
	mustCall(t, backend, "/install", lab.Request{Room: roomID, Plan: plan})
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	viewer, err := client.Dial(ctx, "ws://127.0.0.1:18301/ws", nil, api.Cursor{Room: roomID})
	if err != nil {
		t.Fatal(err)
	}
	defer viewer.Close()
	accepted := make([]api.Event, 0, 3)
	httpClient := &http.Client{Timeout: 3 * time.Second}
	for i := 0; i < 3; i++ {
		req := api.AppendRequest{Key: api.BusinessKey{Room: roomID, UID: "demo", Scope: "r03", ClientMsgID: fmt.Sprint(i)}, OriginalBody: []byte(fmt.Sprintf("r03-event-%d", i))}
		wire, _ := json.Marshal(req)
		request, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://127.0.0.1:18301/send", bytes.NewReader(wire))
		if err != nil {
			t.Fatal(err)
		}
		request.Header.Set("Content-Type", "application/json")
		response, err := httpClient.Do(request)
		if err != nil {
			t.Fatal(err)
		}
		var result api.AcceptResult
		err = json.NewDecoder(response.Body).Decode(&result)
		response.Body.Close()
		if err != nil || result.Code != api.CodeAccepted || result.Event == nil {
			t.Fatalf("append %d: %+v %v", i, result, err)
		}
		accepted = append(accepted, *result.Event)
		got := next(t, viewer, 5*time.Second)
		if !reflect.DeepEqual(got, *result.Event) {
			t.Fatalf("live event changed: %+v", got)
		}
	}
	end := accepted[len(accepted)-1].Seq
	var history archive.Prefix
	for {
		wire, _ := json.Marshal(archive.PrefixRequest{Room: roomID, UntilSeq: end, MaxBytes: 1 << 20})
		request, _ := http.NewRequestWithContext(ctx, http.MethodPost, "http://127.0.0.1:18401/history", bytes.NewReader(wire))
		response, err := httpClient.Do(request)
		if err != nil {
			t.Fatal(err)
		}
		var reply struct {
			Code    api.Code
			Message string
			Prefix  archive.Prefix
		}
		err = json.NewDecoder(response.Body).Decode(&reply)
		response.Body.Close()
		if err != nil {
			t.Fatal(err)
		}
		if reply.Code == api.CodeOK && reply.Prefix.Complete {
			history = reply.Prefix
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("archive never visible: %+v", reply)
		case <-time.After(100 * time.Millisecond):
		}
	}
	if !reflect.DeepEqual(history.Events, accepted) {
		t.Fatal("SQL canonical set differs from ACK set")
	}
	replay := mustCall(t, backend, "/range", lab.Request{Range: api.ReadRangeRequest{Room: roomID, UntilSeq: end, MaxBytes: 1 << 20}}).Range
	if !replay.Complete || !reflect.DeepEqual(replay.Events, accepted) {
		t.Fatalf("Replay differs: %+v", replay)
	}
	reconnected, err := client.Dial(ctx, "ws://127.0.0.1:18302/ws", nil, api.Cursor{Room: roomID, Seq: accepted[0].Seq})
	if err != nil {
		t.Fatal(err)
	}
	defer reconnected.Close()
	for _, want := range accepted[1:] {
		got := next(t, reconnected, 5*time.Second)
		if !reflect.DeepEqual(got, want) {
			t.Fatal("reconnect changed canonical event")
		}
	}
	t.Log("external real stack: accepted=3, first-viewer=3, SQL=3, Replay=3, reconnect=2; canonical equality passed")
}
