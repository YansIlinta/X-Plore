package edge

import (
	"encoding/json"
	"reflect"
	"testing"

	"github.com/YansIlinta/X-Plore/api"
)

func TestRequestWireFieldsMatchSchema(t *testing.T) {
	for _, tc := range []struct {
		name    string
		request Request
		want    map[string]any
	}{
		{"join", Request{Type: "join", RequestID: "j", Room: "r", AfterSeq: 10}, map[string]any{"type": "join", "request_id": "j", "room": "r", "after_seq": "10"}},
		{"leave", Request{Type: "leave", RequestID: "l", Room: "r"}, map[string]any{"type": "leave", "request_id": "l", "room": "r"}},
		{"ping", Request{Type: "ping", RequestID: "p"}, map[string]any{"type": "ping", "request_id": "p"}},
		{"append", Request{Type: "append", RequestID: "a", Key: api.BusinessKey{Room: "r", UID: "u", Scope: "s", ClientMsgID: "m"}}, map[string]any{"type": "append", "request_id": "a", "key": map[string]any{"room": "r", "uid": "u", "scope": "s", "client_msg_id": "m"}, "original_body": "", "offset_ms": "0"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data, err := json.Marshal(tc.request)
			if err != nil {
				t.Fatal(err)
			}
			var got map[string]any
			if err = json.Unmarshal(data, &got); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("wire=%s want=%v", data, tc.want)
			}
		})
	}
}
