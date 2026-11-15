// Package api 定义唯一业务类型；xplore.proto 是内部 RPC 合同，ws.schema.json 是外部 JSON 合同。
// R00 不生成 protobuf/gRPC runtime，不提供可接纳请求的服务实现。
package api

type BusinessKey struct {
	Room        string `json:"room"`
	UID         string `json:"uid"`
	Scope       string `json:"scope"`
	ClientMsgID string `json:"client_msg_id"`
}

// Event 只表示已 commit/apply 的不可变规范事件。Seq 可以跳号，PrevSeq 才是链边界。
// Hash 字符串是 protobuf bytes 的标准 base64 表示；AcceptedAt 是 Unix 毫秒。
type Event struct {
	Room            string      `json:"room"`
	Seq             uint64      `json:"seq,string"`
	PrevSeq         uint64      `json:"prev_seq,string"`
	GroupID         string      `json:"group_id"`
	AcceptedIndex   uint64      `json:"accepted_index,string"`
	OwnerEpoch      uint64      `json:"owner_epoch,string"`
	AcceptViewEpoch uint64      `json:"accept_view_epoch,string"`
	Key             BusinessKey `json:"key"`
	OriginalHash    string      `json:"original_hash"`
	PayloadHash     string      `json:"payload_hash"`
	Body            []byte      `json:"body"`
	AcceptedAt      int64       `json:"accepted_at,string"`
}

type Code string

const (
	// CodeOK 只表示非接纳操作成功；不能代替 ACK_ACCEPTED。
	CodeOK            Code = "OK"
	CodeAccepted      Code = "ACK_ACCEPTED"
	CodeUnknown       Code = "UNKNOWN"
	CodeNotLeader     Code = "NOT_LEADER"
	CodeNotOwner      Code = "NOT_OWNER"
	CodeBusy          Code = "BUSY"
	CodeConflict      Code = "ID_CONFLICT"
	CodeScopeExpired  Code = "SCOPE_EXPIRED"
	CodeUnsupported   Code = "UNSUPPORTED"
	CodeInvalidConfig Code = "INVALID_CONFIG"
	CodeUnavailable   Code = "UNAVAILABLE"
	CodeExpired       Code = "EXPIRED"
	CodeNeedReplay    Code = "NEED_REPLAY"
	CodeViewChanged   Code = "VIEW_CHANGED"
)

type StatusError struct {
	Code    Code   `json:"code"`
	Message string `json:"message"`
}

func (e *StatusError) Error() string { return string(e.Code) + ": " + e.Message }

// Cursor 的 Seq 是完整已展示事件，而非收到但尚未接上的最大 seq。
type Cursor struct {
	Room string `json:"room"`
	Seq  uint64 `json:"seq,string"`
}

type AppendRequest struct {
	Key          BusinessKey `json:"key"`
	OriginalBody []byte      `json:"original_body"`
	Body         []byte      `json:"body"`
	OffsetMS     int64       `json:"offset_ms,string"`
	OwnerEpoch   uint64      `json:"owner_epoch,string"`
}

// Accepted 只能在正文、原结果经 Raft 多数持久化并 commit/apply 后返回。
// UNKNOWN 表示结果待确认；客户端只能用原 Key 查询/重试。
type AcceptResult struct {
	Code    Code   `json:"code"`
	Event   *Event `json:"event,omitempty"`
	Message string `json:"message,omitempty"`
}

type ReadHead struct {
	Room           string `json:"room"`
	Accepted       uint64 `json:"accepted,string"`
	MinAvailable   uint64 `json:"min_available,string"`
	ViewEpoch      uint64 `json:"view_epoch,string"`
	ArchiveVisible uint64 `json:"archive_visible,string"`
}

type ReadRangeRequest struct {
	Room     string `json:"room"`
	AfterSeq uint64 `json:"after_seq,string"`
	UntilSeq uint64 `json:"until_seq,string"`
	MaxBytes uint64 `json:"max_bytes,string"`
}

type ReadRangeResult struct {
	Events     []Event `json:"events"`
	NextCursor Cursor  `json:"next_cursor"`
	UntilSeq   uint64  `json:"until_seq,string"`
	Complete   bool    `json:"complete"`
	Pending    bool    `json:"pending"`
}
