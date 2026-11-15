package edge

import (
	"encoding/json"
	"github.com/YansIlinta/X-Plore/api"
	"strconv"
)

// Request 的 AfterSeq 是客户端最后完整展示的边界，不是收到的最大序号。
type Request struct {
	Type         string          `json:"type"`
	RequestID    string          `json:"request_id"`
	Room         string          `json:"room,omitempty"`
	AfterSeq     uint64          `json:"after_seq,string"`
	Key          api.BusinessKey `json:"key,omitempty"`
	OriginalBody []byte          `json:"original_body,omitempty"`
	OffsetMS     int64           `json:"offset_ms,string"`
}

type EventsMessage struct {
	Type       string      `json:"type"`
	RequestID  string      `json:"request_id"`
	Mode       string      `json:"mode"`
	Events     []api.Event `json:"events"`
	NextCursor api.Cursor  `json:"next_cursor"`
	UntilSeq   uint64      `json:"until_seq,string"`
	Complete   bool        `json:"complete"`
	Pending    bool        `json:"pending"`
}

type ResultMessage struct {
	Type      string     `json:"type"`
	RequestID string     `json:"request_id"`
	Code      api.Code   `json:"code"`
	Message   string     `json:"message,omitempty"`
	Event     *api.Event `json:"event,omitempty"`
}

func (r Request) MarshalJSON() ([]byte, error) {
	fields := map[string]any{"type": r.Type, "request_id": r.RequestID}
	switch r.Type {
	case "join":
		fields["room"] = r.Room
		fields["after_seq"] = strconv.FormatUint(r.AfterSeq, 10)
	case "leave":
		fields["room"] = r.Room
	case "append":
		fields["key"] = r.Key
		body := r.OriginalBody
		if body == nil {
			body = []byte{}
		}
		fields["original_body"] = body
		fields["offset_ms"] = strconv.FormatInt(r.OffsetMS, 10)
	}
	return json.Marshal(fields)
}
func (r ResultMessage) MarshalJSON() ([]byte, error) {
	fields := map[string]any{"type": r.Type, "request_id": r.RequestID, "code": r.Code}
	if r.Type == "error" {
		fields["message"] = r.Message
	}
	if r.Event != nil {
		fields["event"] = r.Event
	}
	return json.Marshal(fields)
}
