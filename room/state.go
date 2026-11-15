// 房间仲裁与去重移植自 X-Plore reliable-v2，源 SHA 806470b26d3f3c41fbf7079fcd647b2925d28d73。
package room

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/YansIlinta/X-Plore/api"
	"github.com/YansIlinta/X-Plore/archive"
	"github.com/YansIlinta/X-Plore/fanout"
)

const (
	BlockSize   uint64 = 1000
	LeaseTicks  uint64 = 12
	MaxSequence uint64 = 1<<63 - 1
	// R01 仅接纳小数据；正文回收和流式快照留给 R09。
	MaxEvents       = 4096
	MaxBodyBytes    = 64 << 10
	MaxPayloadBytes = 8 << 20
	MaxViewTargets  = 4096
	MaxViewArcs     = 32
	MaxViewBytes    = 1 << 20
	// MySQL and PostgreSQL archive schemas share byte-bounded unique keys.
	MaxArchiveIdentifierBytes = 255
)

var ErrNotFound = errors.New("room: not found")

type Config struct{ GroupID string }
type Error struct {
	Code       api.Code
	Message    string
	KnownEpoch uint64
}

func (e *Error) Error() string       { return fmt.Sprintf("%s: %s", e.Code, e.Message) }
func (e *Error) CodeValue() api.Code { return e.Code }

type Lease struct {
	Owner                                string
	Epoch, DeadlineTick, LeaseGeneration uint64
}
type SeqBlock struct{ Lo, Hi, Epoch uint64 }
type RoomState struct {
	Owner                                                                      string
	Epoch, DeadlineTick, LeaseGeneration, ReservedHi, NextSeq, LastAcceptedSeq uint64
	CurrentView, PreviousView                                                  *fanout.CommittedView
}
type ClockState struct {
	Tick         uint64
	ServerTimeMS int64
}
type Command struct {
	Kind, RequestID, Room, Owner string
	Epoch                        uint64
	UID, ScopeID                 string
	ExpiresTick, ExpectedTick    uint64
	ServerTimeMS                 int64
	Accept                       *api.AppendRequest
	ExpectedView                 uint64
	Plan                         *fanout.CandidatePlan
	PlanID                       string
	RetiredTargets               []RetiredTarget
	PublishedFrom, PublishedNext *archive.PublishCheckpoint
}
type ApplyResult struct {
	Lease    *Lease
	Block    *SeqBlock
	Accepted *api.AcceptResult
	View     *fanout.CommittedView
	Error    *Error
}
type RetiredTarget struct {
	Target                     fanout.Target
	Stopped, ReplayEstablished bool
}
type ViewRecord struct {
	View           fanout.CommittedView
	Retired        bool
	RetiredTargets []RetiredTarget
}
type RaftNode interface {
	Propose(context.Context, []byte, string) (uint64, error)
	Barrier(context.Context) (uint64, error)
}

func Encode(command Command) ([]byte, error) { return json.Marshal(command) }

// offset 是原请求的一部分，重试不得在相同正文下改变播放位置。
func PayloadHash(body []byte, offset int64) string {
	if body == nil {
		body = []byte{}
	}
	data, _ := json.Marshal(struct {
		Body     []byte `json:"body"`
		OffsetMS int64  `json:"offset_ms"`
	}{body, offset})
	sum := sha256.Sum256(data)
	return base64.StdEncoding.EncodeToString(sum[:])
}
func fail(code api.Code, message string, epoch uint64) ApplyResult {
	return ApplyResult{Error: &Error{code, message, epoch}}
}
func lease(room RoomState) *Lease {
	return &Lease{room.Owner, room.Epoch, room.DeadlineTick, room.LeaseGeneration}
}
func block(room RoomState) *SeqBlock {
	return &SeqBlock{room.ReservedHi - BlockSize + 1, room.ReservedHi, room.Epoch}
}

func archiveIdentifiersValid(key api.BusinessKey) bool {
	return len(key.Room) <= MaxArchiveIdentifierBytes && len(key.UID) <= MaxArchiveIdentifierBytes && len(key.Scope) <= MaxArchiveIdentifierBytes && len(key.ClientMsgID) <= MaxArchiveIdentifierBytes
}
