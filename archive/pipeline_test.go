package archive

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/YansIlinta/X-Plore/api"
	"github.com/twmb/franz-go/pkg/kgo"
)

type exportFixture struct {
	events      []*api.Event
	checkpoint  PublishCheckpoint
	failAdvance bool
}

func (f *exportFixture) ListCommitted(ctx context.Context, after uint64, limit int) ([]*api.Event, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	out := make([]*api.Event, 0, limit)
	for _, event := range f.events {
		if event.AcceptedIndex > after && len(out) < limit {
			copy := cloneEvent(*event)
			out = append(out, &copy)
		}
	}
	return out, nil
}

func (f *exportFixture) Published(context.Context) (PublishCheckpoint, error) {
	return f.checkpoint, nil
}

func (f *exportFixture) AdvancePublished(_ context.Context, from, to PublishCheckpoint) error {
	if f.failAdvance {
		f.failAdvance = false
		return errors.New("checkpoint unavailable")
	}
	if f.checkpoint != from {
		return failure(api.CodeConflict, "checkpoint changed")
	}
	f.checkpoint = to
	return nil
}

type failAckOnce struct {
	EventLog
	fail bool
}

func (l *failAckOnce) Ack(ctx context.Context, assignment Assignment, through SourcePosition) error {
	if l.fail {
		l.fail = false
		return errors.New("ack unavailable")
	}
	return l.EventLog.Ack(ctx, assignment, through)
}

func TestExporterRetriesOriginalBatchAfterCheckpointFailure(t *testing.T) {
	ctx := context.Background()
	first, second := event(10, 0, "a"), event(1001, 10, "b")
	first.AcceptedIndex, second.AcceptedIndex = 7, 11
	source := &exportFixture{
		events:      []*api.Event{&first, &second},
		checkpoint:  PublishCheckpoint{Engine: "memory", Stream: "events", Partitions: 2},
		failAdvance: true,
	}
	log := NewMemoryEventLog()
	exporter := Exporter{Source: source, Log: log, Engine: "memory", Stream: "events", Partitions: 2, MaxBytes: maxPipelineBytes}
	if n, err := exporter.Step(ctx); n != 0 || err == nil {
		t.Fatalf("checkpoint failure reported as success: n=%d err=%v", n, err)
	}
	if n, err := exporter.Step(ctx); n != 2 || err != nil {
		t.Fatalf("retry: n=%d err=%v", n, err)
	}
	if source.checkpoint.Through != 11 {
		t.Fatalf("checkpoint=%+v", source.checkpoint)
	}
	total := 0
	for _, records := range log.records {
		total += len(records)
	}
	if total != 4 {
		t.Fatalf("confirmed records=%d, want original batch replayed", total)
	}
	for _, records := range log.records {
		if len(records) != 4 || !sameEvent(records[0], records[2]) || !sameEvent(records[1], records[3]) {
			t.Fatal("checkpoint retry changed an immutable event")
		}
	}
}

func TestExporterRejectsOversizedFirstEvent(t *testing.T) {
	large := event(1, 0, "large")
	large.Body = make([]byte, maxPipelineBytes)
	source := &exportFixture{events: []*api.Event{&large}, checkpoint: PublishCheckpoint{Engine: "memory", Stream: "events", Partitions: 1}}
	_, err := (Exporter{Source: source, Log: NewMemoryEventLog(), Engine: "memory", Stream: "events", Partitions: 1, MaxBytes: maxPipelineBytes}).Step(context.Background())
	expectCode(t, err, api.CodeBusy)
}

func TestExporterInitializesMappingBeforeProduce(t *testing.T) {
	first := event(1, 0, "a")
	source := &exportFixture{events: []*api.Event{&first}, failAdvance: true}
	log := NewMemoryEventLog()
	exporter := Exporter{Source: source, Log: log, Engine: "memory", Stream: "events", Partitions: 1, MaxBytes: maxPipelineBytes}
	if _, err := exporter.Step(context.Background()); err == nil {
		t.Fatal("mapping initialization failure was ignored")
	}
	if len(log.records) != 0 {
		t.Fatal("event produced before mapping became durable")
	}
	if n, err := exporter.Step(context.Background()); n != 1 || err != nil {
		t.Fatalf("initialized export: n=%d err=%v", n, err)
	}
}

func TestWorkerRecoversCommitBeforeAck(t *testing.T) {
	ctx := context.Background()
	base := NewMemoryEventLog()
	source := Source{Engine: "memory", Stream: "events", Shard: "0"}
	if _, err := base.Produce(ctx, source, []api.Event{event(10, 0, "a"), event(1001, 10, "b")}); err != nil {
		t.Fatal(err)
	}
	log := &failAckOnce{EventLog: base, fail: true}
	worker := Worker{Log: log, History: NewMemoryHistoryStore(), Assignment: Assignment{Consumer: "archive", Source: source, Generation: 1}, MaxBytes: maxPipelineBytes}
	if n, err := worker.Step(ctx); n != 0 || err == nil {
		t.Fatalf("commit-before-ack failure: n=%d err=%v", n, err)
	}
	if n, err := worker.Step(ctx); n != 2 || err != nil {
		t.Fatalf("prefix verification recovery: n=%d err=%v", n, err)
	}
	position, err := base.Assign(ctx, worker.Assignment)
	if err != nil || position.Token != "2" {
		t.Fatalf("broker checkpoint=%+v err=%v", position, err)
	}
}

func TestWorkerPoisonAndStaleGenerationBlock(t *testing.T) {
	ctx := context.Background()
	log := NewMemoryEventLog()
	history := NewMemoryHistoryStore()
	source := Source{Engine: "memory", Stream: "events", Shard: "0"}
	assignment := Assignment{Consumer: "archive", Source: source, Generation: 2}
	checkpoint, err := history.Checkpoint(ctx, assignment)
	if err != nil {
		t.Fatal(err)
	}
	canonical := event(10, 0, "a")
	position := Position(source, "1")
	if err := history.ApplyBatch(ctx, ArchiveBatch{Assignment: assignment, From: checkpoint.Position, Through: position, Events: []api.Event{canonical}}); err != nil {
		t.Fatal(err)
	}
	poison := canonical
	poison.Body = []byte("different")
	if _, err := log.Produce(ctx, source, []api.Event{poison}); err != nil {
		t.Fatal(err)
	}
	worker := Worker{Log: log, History: history, Assignment: assignment, MaxBytes: maxPipelineBytes}
	_, err = worker.Step(ctx)
	expectCode(t, err, api.CodeConflict)
	stale := worker
	stale.Assignment.Generation = 1
	_, err = stale.Step(ctx)
	expectCode(t, err, api.CodeConflict)
}

func TestWorkerVerifiesCommittedInvisibleEvent(t *testing.T) {
	ctx := context.Background()
	log := NewMemoryEventLog()
	history := NewMemoryHistoryStore()
	source := Source{Engine: "memory", Stream: "events", Shard: "0"}
	assignment := Assignment{Consumer: "archive", Source: source, Generation: 1}
	checkpoint, err := history.Checkpoint(ctx, assignment)
	if err != nil {
		t.Fatal(err)
	}
	disconnected := event(1001, 10, "b")
	position := Position(source, "1")
	if err := history.ApplyBatch(ctx, ArchiveBatch{Assignment: assignment, From: checkpoint.Position, Through: position, Events: []api.Event{disconnected}}); err != nil {
		t.Fatal(err)
	}
	if _, err := log.Produce(ctx, source, []api.Event{disconnected}); err != nil {
		t.Fatal(err)
	}
	worker := Worker{Log: log, History: history, Assignment: assignment, MaxBytes: maxPipelineBytes}
	if n, err := worker.Step(ctx); n != 1 || err != nil {
		t.Fatalf("invisible recovery: n=%d err=%v", n, err)
	}
}

func TestWorkerDBAheadEmptyBrokerIsUnavailable(t *testing.T) {
	ctx := context.Background()
	history := NewMemoryHistoryStore()
	source := Source{Engine: "memory", Stream: "events", Shard: "0"}
	assignment := Assignment{Consumer: "archive", Source: source, Generation: 1}
	checkpoint, _ := history.Checkpoint(ctx, assignment)
	if err := history.ApplyBatch(ctx, ArchiveBatch{Assignment: assignment, From: checkpoint.Position, Through: Position(source, "1"), Events: []api.Event{event(1, 0, "a")}}); err != nil {
		t.Fatal(err)
	}
	_, err := (Worker{Log: NewMemoryEventLog(), History: history, Assignment: assignment, MaxBytes: maxPipelineBytes}).Step(ctx)
	expectCode(t, err, api.CodeUnavailable)
}

func TestKafkaInitialPositionAndPoisonLocation(t *testing.T) {
	source := Source{Engine: "kafka", Stream: "events", Shard: "0"}
	position := kafkaPosition(source, 0)
	if position.Token != "" {
		t.Fatalf("initial token=%q", position.Token)
	}
	if offset, err := kafkaOffset(source, position); err != nil || offset != 0 {
		t.Fatalf("initial offset=%d err=%v", offset, err)
	}
	e := event(1, 0, "a")
	wire, _ := EventBytes(e)
	partition := int32(roomPartition(e.Room, 2))
	if _, err := decodeKafkaEvent(&kgo.Record{Offset: 17, Key: []byte("wrong"), Value: wire}, partition, 2); err == nil || !strings.Contains(err.Error(), "offset 17") {
		t.Fatalf("poison location missing: %v", err)
	}
}

func TestEventBytesAndMemoryFetchUseFullJSONBudget(t *testing.T) {
	e := event(10, 0, "a")
	wire, err := EventBytes(e)
	if err != nil {
		t.Fatal(err)
	}
	if eventBytes(e) != len(wire) {
		t.Fatal("event byte budget differs from JSON")
	}
	log := NewMemoryEventLog()
	source := Source{Engine: "memory", Stream: "events", Shard: "0"}
	if _, err := log.Produce(context.Background(), source, []api.Event{e}); err != nil {
		t.Fatal(err)
	}
	assignment := Assignment{Consumer: "archive", Source: source, Generation: 1}
	start, err := log.Assign(context.Background(), assignment)
	if err != nil {
		t.Fatal(err)
	}
	_, err = log.Fetch(context.Background(), assignment, start, len(wire)-1)
	expectCode(t, err, api.CodeBusy)
}

func TestMemoryHistoryRejectsInvisibleCursorAndTinyBudget(t *testing.T) {
	ctx := context.Background()
	h := NewMemoryHistoryStore()
	a := Assignment{Consumer: "test", Source: Source{Engine: "memory", Stream: "test", Shard: "0"}, Generation: 1}
	cp, err := h.Checkpoint(ctx, a)
	if err != nil {
		t.Fatal(err)
	}
	visible, orphan := event(10, 0, "visible"), event(5, 3, "orphan")
	if err := h.ApplyBatch(ctx, ArchiveBatch{Assignment: a, From: cp.Position, Through: Position(a.Source, "2"), Events: []api.Event{visible, orphan}}); err != nil {
		t.Fatal(err)
	}
	_, err = h.ReadPrefix(ctx, PrefixRequest{Room: "r", AfterSeq: 5, UntilSeq: 10, MaxBytes: 1 << 20})
	expectCode(t, err, api.CodeNeedReplay)
	_, err = h.ReadPrefix(ctx, PrefixRequest{Room: "r", UntilSeq: 10, MaxBytes: 1})
	expectCode(t, err, api.CodeBusy)
}

type blockedProducer struct {
	EventLog
	entered chan struct{}
}

func (b blockedProducer) Produce(ctx context.Context, _ Source, _ []api.Event) ([]SourcePosition, error) {
	close(b.entered)
	<-ctx.Done()
	return nil, ctx.Err()
}
func TestExporterCancellationDoesNotAdvanceCheckpoint(t *testing.T) {
	e := event(10, 0, "cancel")
	e.AcceptedIndex = 7
	source := &exportFixture{events: []*api.Event{&e}, checkpoint: PublishCheckpoint{Engine: "memory", Stream: "cancel", Partitions: 1}}
	producer := blockedProducer{EventLog: NewMemoryEventLog(), entered: make(chan struct{})}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := (Exporter{Source: source, Log: producer, Engine: "memory", Stream: "cancel", Partitions: 1, MaxBytes: 1 << 20}).Step(ctx)
		done <- err
	}()
	<-producer.entered
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if source.checkpoint.Through != 0 {
		t.Fatal("canceled broker call advanced durable checkpoint")
	}
}
