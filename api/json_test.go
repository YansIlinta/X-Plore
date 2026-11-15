package api

import (
	"encoding/json"
	"math"
	"os"
	"regexp"
	"strings"
	"testing"
)

func exampleEvent() Event {
	return Event{Room: "r", Seq: math.MaxUint64, PrevSeq: 10, GroupID: "g", AcceptedIndex: math.MaxUint64, OwnerEpoch: 1, AcceptViewEpoch: 2, Key: BusinessKey{Room: "r", UID: "u", Scope: "s", ClientMsgID: "m"}, OriginalHash: "aA==", PayloadHash: "cA==", Body: []byte("hello"), AcceptedAt: math.MaxInt64}
}

func TestEventJSONIntegerBoundaries(t *testing.T) {
	for _, acceptedAt := range []int64{math.MinInt64, 0, math.MaxInt64} {
		event := exampleEvent()
		event.AcceptedAt = acceptedAt
		data, err := json.Marshal(event)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(data), `"seq":"18446744073709551615"`) {
			t.Fatalf("lost uint64 precision: %s", data)
		}
		var got Event
		if err := json.Unmarshal(data, &got); err != nil {
			t.Fatal(err)
		}
		if got.Seq != event.Seq || got.AcceptedAt != acceptedAt || string(got.Body) != "hello" {
			t.Fatalf("roundtrip mismatch: %+v", got)
		}
	}
}

func TestEventRejectsInvalidWireNumbers(t *testing.T) {
	data, err := json.Marshal(exampleEvent())
	if err != nil {
		t.Fatal(err)
	}
	for _, field := range []string{"seq", "prev_seq", "accepted_index", "owner_epoch", "accept_view_epoch", "accepted_at"} {
		for _, bad := range []string{`1`, `null`, `"-1"`, `"+1"`, `"01"`, `"1e3"`, `"1.0"`, `""`, `"18446744073709551616"`} {
			if field == "accepted_at" && bad == `"-1"` {
				continue
			}
			t.Run(field+"/"+bad, func(t *testing.T) {
				var fields map[string]json.RawMessage
				if err := json.Unmarshal(data, &fields); err != nil {
					t.Fatal(err)
				}
				fields[field] = json.RawMessage(bad)
				mutated, err := json.Marshal(fields)
				if err != nil {
					t.Fatal(err)
				}
				var got Event
				if err := json.Unmarshal(mutated, &got); err == nil {
					t.Fatalf("accepted %s", mutated)
				}
			})
		}
	}
	for _, bad := range []string{`"9223372036854775808"`, `"-9223372036854775809"`, `"-0"`} {
		mutated := strings.Replace(string(data), `"accepted_at":"9223372036854775807"`, `"accepted_at":`+bad, 1)
		var got Event
		if err := json.Unmarshal([]byte(mutated), &got); err == nil {
			t.Fatalf("accepted %s", mutated)
		}
	}
}

// schema 自身的精确整数边界须与 Go 解码一致；不引入通用 schema runtime。
func TestWSSchemaIntegerBounds(t *testing.T) {
	data, err := os.ReadFile("ws.schema.json")
	if err != nil {
		t.Fatal(err)
	}
	var schema struct {
		Defs map[string]struct {
			Pattern string `json:"pattern"`
		} `json:"$defs"`
	}
	if err := json.Unmarshal(data, &schema); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name           string
		valid, invalid []string
	}{
		{"uint64", []string{"0", "10", "18446744073709551615"}, []string{"-1", "01", "+1", "1e3", "18446744073709551616", "99999999999999999999"}},
		{"int64", []string{"0", "-1", "9223372036854775807", "-9223372036854775808"}, []string{"-0", "01", "+1", "9223372036854775808", "-9223372036854775809"}},
	} {
		pattern := regexp.MustCompile(schema.Defs[tc.name].Pattern)
		for _, value := range tc.valid {
			if !pattern.MatchString(value) {
				t.Errorf("%s rejects %s", tc.name, value)
			}
		}
		for _, value := range tc.invalid {
			if pattern.MatchString(value) {
				t.Errorf("%s accepts %s", tc.name, value)
			}
		}
	}
}

func TestEventRejectsMissingAndNoncanonicalFields(t *testing.T) {
	data, err := json.Marshal(exampleEvent())
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ field, value string }{
		{"seq", ""}, {"key", "null"}, {"body", "null"}, {"body", `"aGk=\\n"`}, {"payload_hash", `"abcd!"`}, {"original_hash", `"aB=="`},
	} {
		var fields map[string]json.RawMessage
		if err := json.Unmarshal(data, &fields); err != nil {
			t.Fatal(err)
		}
		if tc.value == "" {
			delete(fields, tc.field)
		} else {
			fields[tc.field] = json.RawMessage(tc.value)
		}
		mutated, err := json.Marshal(fields)
		if err != nil {
			t.Fatal(err)
		}
		var got Event
		if err := json.Unmarshal(mutated, &got); err == nil {
			t.Fatalf("accepted %s", mutated)
		}
	}
}
