// Package archive 定义异步导出与规范历史；所有 Memory 实现只用于组件测试。
package archive

import (
	"context"
	"encoding/json"

	"github.com/YansIlinta/X-Plore/api"
)

type Source struct{ Engine, Stream, Shard string }

// Token 只由对应适配器解释，不同 Source 的位点不得比较。
type SourcePosition struct{ Engine, Stream, Shard, Token string }

func (p SourcePosition) Source() Source { return Source{p.Engine, p.Stream, p.Shard} }
func Position(s Source, token string) SourcePosition {
	return SourcePosition{s.Engine, s.Stream, s.Shard, token}
}

type Assignment struct {
	Consumer   string
	Source     Source
	Generation uint64
}
type Record struct {
	Position SourcePosition
	Event    api.Event
}
type Checkpoint struct {
	Position   SourcePosition
	Generation uint64
}
type ArchiveBatch struct {
	Assignment    Assignment
	From, Through SourcePosition
	Events        []api.Event
}
type PrefixRequest struct {
	Room               string
	AfterSeq, UntilSeq uint64
	MaxBytes           int
}
type Prefix struct {
	Events              []api.Event
	NextCursor, Visible uint64
	Complete            bool
}

type PublishCheckpoint struct {
	Engine, Stream string
	Partitions     int
	Through        uint64
}

type ExportSource interface {
	ListCommitted(context.Context, uint64, int) ([]*api.Event, error)
	Published(context.Context) (PublishCheckpoint, error)
	AdvancePublished(context.Context, PublishCheckpoint, PublishCheckpoint) error
}

// Checkpoint 取得/提升 generation 并返回原位点；旧消费者不能再写入。
// ApplyBatch 在同一事务核对 From、规范事件三唯一键、推进 prev 可见链和 Through。
// 调用方必须先由 EventLog 适配器证明 From→Through 为连续来源前缀；HistoryStore 不解释 Token 大小。
// ReadPrefix 不越过当前 visible；未达到固定 UntilSeq 时 Complete=false。
// R03: MaxBytes按完整Event JSON记账；首条都放不下返回BUSY，已有前缀则返回分页。
type HistoryStore interface {
	ApplyBatch(context.Context, ArchiveBatch) error
	ReadPrefix(context.Context, PrefixRequest) (Prefix, error)
	Checkpoint(context.Context, Assignment) (Checkpoint, error)
}

// HistoryVerifier 核验崩溃重放时已持久但可能尚不可见的事件；
// 不能依赖prev可见链，也不推进历史或来源checkpoint。
type HistoryVerifier interface {
	VerifyEvents(context.Context, Assignment, SourcePosition, []api.Event) error
}

// Ack 只确认已 Fetch 的连续前缀。Produce 成功不是业务 ACK，也不授权正文 GC。
type EventLog interface {
	Produce(context.Context, Source, []api.Event) ([]SourcePosition, error)
	Assign(context.Context, Assignment) (SourcePosition, error)
	Fetch(context.Context, Assignment, SourcePosition, int) ([]Record, error)
	Ack(context.Context, Assignment, SourcePosition) error
}

func failure(code api.Code, message string) error {
	return &api.StatusError{Code: code, Message: message}
}
func cloneEvent(e api.Event) api.Event { e.Body = append([]byte(nil), e.Body...); return e }

// EventBytes 统一Kafka正文与回放预算，避免只算body低估完整事件。
func EventBytes(e api.Event) ([]byte, error) { return json.Marshal(e) }

func eventBytes(e api.Event) int {
	b, err := EventBytes(e)
	if err != nil {
		panic(err)
	}
	return len(b)
}
