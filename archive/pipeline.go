package archive

import (
	"context"
	"fmt"
	"hash/fnv"

	"github.com/YansIlinta/X-Plore/api"
)

const (
	maxPipelineBytes  = 1 << 20
	maxPipelineEvents = 500
)

type Exporter struct {
	Source               ExportSource
	Log                  EventLog
	Engine, Stream       string
	Partitions, MaxBytes int
}

func (e Exporter) Step(ctx context.Context) (int, error) {
	if e.Source == nil || e.Log == nil || e.Engine == "" || e.Stream == "" || e.Partitions < 1 || e.MaxBytes < 1 || e.MaxBytes > maxPipelineBytes {
		return 0, failure(api.CodeInvalidConfig, "invalid exporter configuration")
	}
	from, err := e.Source.Published(ctx)
	if err != nil {
		return 0, err
	}
	if from == (PublishCheckpoint{}) {
		initialized := PublishCheckpoint{Engine: e.Engine, Stream: e.Stream, Partitions: e.Partitions}
		if err := e.Source.AdvancePublished(ctx, from, initialized); err != nil {
			return 0, err
		}
		from = initialized
	}
	want := PublishCheckpoint{Engine: e.Engine, Stream: e.Stream, Partitions: e.Partitions, Through: from.Through}
	if from != want {
		return 0, failure(api.CodeConflict, "published mapping differs from exporter mapping")
	}
	events, err := e.Source.ListCommitted(ctx, from.Through, maxPipelineEvents)
	if err != nil {
		return 0, err
	}
	if len(events) == 0 {
		return 0, nil
	}
	selected := make([]api.Event, 0, len(events))
	used := 0
	for _, event := range events {
		wire, err := EventBytes(*event)
		if err != nil {
			return 0, err
		}
		if used+len(wire) > e.MaxBytes {
			if len(selected) == 0 {
				return 0, failure(api.CodeBusy, "next committed event exceeds exporter byte limit")
			}
			break
		}
		selected = append(selected, cloneEvent(*event))
		used += len(wire)
	}
	byPartition := make([][]api.Event, e.Partitions)
	for _, event := range selected {
		partition := roomPartition(event.Room, e.Partitions)
		byPartition[partition] = append(byPartition[partition], event)
	}
	for partition, batch := range byPartition {
		if len(batch) == 0 {
			continue
		}
		source := Source{Engine: e.Engine, Stream: e.Stream, Shard: fmt.Sprint(partition)}
		if _, err := e.Log.Produce(ctx, source, batch); err != nil {
			return 0, err
		}
	}
	to := want
	to.Through = selected[len(selected)-1].AcceptedIndex
	if err := e.Source.AdvancePublished(ctx, from, to); err != nil {
		return 0, err
	}
	return len(selected), nil
}

func roomPartition(room string, partitions int) int {
	h := fnv.New64a()
	_, _ = h.Write([]byte(room))
	return int(h.Sum64() % uint64(partitions))
}

type Worker struct {
	Log        EventLog
	History    HistoryStore
	Assignment Assignment
	MaxBytes   int
}

func (w Worker) Step(ctx context.Context) (int, error) {
	if w.Log == nil || w.History == nil || w.Assignment.Consumer == "" || w.Assignment.Generation == 0 || w.MaxBytes < 1 || w.MaxBytes > maxPipelineBytes {
		return 0, failure(api.CodeInvalidConfig, "invalid worker configuration")
	}
	acknowledged, err := w.Log.Assign(ctx, w.Assignment)
	if err != nil {
		return 0, err
	}
	cp, err := w.History.Checkpoint(ctx, w.Assignment)
	if err != nil {
		return 0, err
	}
	if cp.Position != acknowledged {
		return w.verifyCommittedPrefix(ctx, acknowledged, cp.Position)
	}
	records, err := w.Log.Fetch(ctx, w.Assignment, cp.Position, w.MaxBytes)
	if err != nil || len(records) == 0 {
		return 0, err
	}
	events := make([]api.Event, len(records))
	for i := range records {
		events[i] = cloneEvent(records[i].Event)
	}
	through := records[len(records)-1].Position
	if err := w.History.ApplyBatch(ctx, ArchiveBatch{Assignment: w.Assignment, From: cp.Position, Through: through, Events: events}); err != nil {
		return 0, fmt.Errorf("archive source %s/%s/%s from=%q through=%q: %w", w.Assignment.Source.Engine, w.Assignment.Source.Stream, w.Assignment.Source.Shard, cp.Position.Token, through.Token, err)
	}
	if err := w.Log.Ack(ctx, w.Assignment, through); err != nil {
		return 0, err
	}
	return len(records), nil
}

func (w Worker) verifyCommittedPrefix(ctx context.Context, from, target SourcePosition) (int, error) {
	verifier, ok := w.History.(HistoryVerifier)
	if !ok {
		return 0, failure(api.CodeUnsupported, "history adapter cannot verify committed source events")
	}
	records, err := w.Log.Fetch(ctx, w.Assignment, from, w.MaxBytes)
	if err != nil {
		return 0, err
	}
	if len(records) == 0 {
		return 0, failure(api.CodeUnavailable, "broker checkpoint trails history but returned no records")
	}
	through := SourcePosition{}
	events := make([]api.Event, 0, len(records))
	for i, record := range records {
		events = append(events, cloneEvent(record.Event))
		through = record.Position
		if through == target {
			if err := verifier.VerifyEvents(ctx, w.Assignment, target, events); err != nil {
				return 0, err
			}
			if err := w.Log.Ack(ctx, w.Assignment, through); err != nil {
				return 0, err
			}
			return i + 1, nil
		}
	}
	if err := verifier.VerifyEvents(ctx, w.Assignment, target, events); err != nil {
		return 0, err
	}
	if err := w.Log.Ack(ctx, w.Assignment, through); err != nil {
		return 0, err
	}
	return len(records), nil
}
