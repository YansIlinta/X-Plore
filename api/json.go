package api

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"regexp"
)

var unsignedDecimal = regexp.MustCompile(`^(0|[1-9][0-9]*)$`)
var signedDecimal = regexp.MustCompile(`^(0|-?[1-9][0-9]*)$`)

// UnmarshalJSON 在外部事件边界拒绝 JSON number、非规范十进制和缺字段。
// strconv 范围检查由 encoding/json 的 ,string 解码负责；schema 也独立限定精确上下界。
func (e *Event) UnmarshalJSON(data []byte) error {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil {
		return err
	}
	for _, name := range []string{"room", "seq", "prev_seq", "group_id", "accepted_index", "owner_epoch", "accept_view_epoch", "original_hash", "payload_hash", "body", "accepted_at"} {
		var value *string
		if err := json.Unmarshal(fields[name], &value); err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
		if value == nil {
			return fmt.Errorf("%s: string required", name)
		}
		switch name {
		case "seq", "prev_seq", "accepted_index", "owner_epoch", "accept_view_epoch":
			if !unsignedDecimal.MatchString(*value) {
				return fmt.Errorf("%s: invalid unsigned decimal", name)
			}
		case "accepted_at":
			if !signedDecimal.MatchString(*value) {
				return fmt.Errorf("%s: invalid signed decimal", name)
			}
		case "body", "original_hash", "payload_hash":
			decoded, err := base64.StdEncoding.Strict().DecodeString(*value)
			if err != nil {
				return fmt.Errorf("%s: %w", name, err)
			}
			if base64.StdEncoding.EncodeToString(decoded) != *value {
				return fmt.Errorf("%s: noncanonical base64", name)
			}
		default:
			if *value == "" {
				return fmt.Errorf("%s: empty identifier", name)
			}
		}
	}
	type eventJSON Event
	var decoded eventJSON
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&decoded); err != nil {
		return err
	}
	if decoded.Key.Room == "" || decoded.Key.UID == "" || decoded.Key.Scope == "" || decoded.Key.ClientMsgID == "" {
		return fmt.Errorf("key: complete business key required")
	}
	if decoded.Key.Room != decoded.Room {
		return fmt.Errorf("key.room: must equal event room")
	}
	*e = Event(decoded)
	return nil
}

func (e Event) MarshalJSON() ([]byte, error) {
	type eventJSON Event
	wire := eventJSON(e)
	// 空正文仍是 bytes；不能让 nil slice 编码成 schema 不接受的 null。
	if wire.Body == nil {
		wire.Body = []byte{}
	}
	return json.Marshal(wire)
}
