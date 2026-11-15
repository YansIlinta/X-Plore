// Package testevent 提供跨正确性测试复用的规范事件核对器和确定性请求集。
// 它只供测试使用，不是生产接纳或归档路径的一部分。
package testevent

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"math/rand"
	"path/filepath"
	"reflect"
	"runtime"

	"github.com/YansIlinta/X-Plore/api"
)

// Requests 返回不使用全局随机源的确定性请求集。调用方取得租约后填写 OwnerEpoch。
func Requests(count int, seed int64) []api.AppendRequest {
	rng := rand.New(rand.NewSource(seed))
	requests := make([]api.AppendRequest, count)
	for i := range requests {
		body := []byte(fmt.Sprintf("r04-%03d-%016x", i, rng.Uint64()))
		requests[i] = api.AppendRequest{
			Key: api.BusinessKey{
				Room:        "room",
				UID:         "lab-user",
				Scope:       "lab",
				ClientMsgID: fmt.Sprintf("r04-%03d", i),
			},
			OriginalBody: append([]byte(nil), body...),
			Body:         body,
			OffsetMS:     int64(i * 17),
		}
	}
	return requests
}

// Check 核对完整规范字段、长度、唯一业务键/序号和从切片起点开始的 prev 链。
func Check(want, got []api.Event) error {
	if len(want) != len(got) {
		return checkError("Check", -1, "", "length want=%d got=%d", len(want), len(got))
	}
	if err := validChain("want", want); err != nil {
		return err
	}
	if err := validChain("got", got); err != nil {
		return err
	}
	for i := range want {
		if !reflect.DeepEqual(want[i], got[i]) {
			return checkError("Check/compare", i, got[i].Key.ClientMsgID, "canonical event differs: want=%+v got=%+v", want[i], got[i])
		}
	}
	return nil
}

// CheckRequests 核对请求原ID、两种规范哈希及当前真实edge合同中的等正文。
func CheckRequests(requests []api.AppendRequest, events []api.Event) error {
	if len(requests) != len(events) {
		return checkError("CheckRequests", -1, "", "length requests=%d events=%d", len(requests), len(events))
	}
	if err := validChain("CheckRequests/events", events); err != nil {
		return err
	}
	for i := range requests {
		req, event := requests[i], events[i]
		id := req.Key.ClientMsgID
		if event.Key != req.Key {
			return checkError("CheckRequests/key", i, id, "want=%+v got=%+v", req.Key, event.Key)
		}
		if event.OriginalHash != payloadHash(req.OriginalBody, req.OffsetMS) {
			return checkError("CheckRequests/original_hash", i, id, "hash mismatch")
		}
		if event.PayloadHash != payloadHash(req.Body, req.OffsetMS) {
			return checkError("CheckRequests/payload_hash", i, id, "hash mismatch")
		}
		if !bytes.Equal(req.OriginalBody, req.Body) || !bytes.Equal(event.Body, req.Body) {
			return checkError("CheckRequests/body", i, id, "fixture requires original_body=request body=event body")
		}
	}
	return nil
}

func validChain(stage string, events []api.Event) error {
	keys := make(map[api.BusinessKey]int, len(events))
	seqs := make(map[uint64]int, len(events))
	var previous uint64
	if len(events) != 0 {
		previous = events[0].PrevSeq
	}
	for i, event := range events {
		id := event.Key.ClientMsgID
		if first, exists := keys[event.Key]; exists {
			return checkError(stage+"/key", i, id, "duplicate business key first_position=%d", first)
		}
		if first, exists := seqs[event.Seq]; exists {
			return checkError(stage+"/seq", i, id, "duplicate seq=%d first_position=%d", event.Seq, first)
		}
		if event.Seq == 0 || event.PrevSeq >= event.Seq || event.PrevSeq != previous {
			return checkError(stage+"/prev", i, id, "seq=%d prev=%d want_prev=%d", event.Seq, event.PrevSeq, previous)
		}
		keys[event.Key], seqs[event.Seq] = i, i
		previous = event.Seq
	}
	return nil
}

func payloadHash(body []byte, offsetMS int64) string {
	if body == nil {
		body = []byte{}
	}
	wire, _ := json.Marshal(struct {
		Body     []byte `json:"body"`
		OffsetMS int64  `json:"offset_ms"`
	}{body, offsetMS})
	sum := sha256.Sum256(wire)
	return base64.StdEncoding.EncodeToString(sum[:])
}

func checkError(stage string, position int, id, format string, args ...any) error {
	_, file, line, _ := runtime.Caller(2)
	return fmt.Errorf("stage=%s caller=%s:%d position=%d id=%q: %s", stage, filepath.Base(file), line, position, id, fmt.Sprintf(format, args...))
}
