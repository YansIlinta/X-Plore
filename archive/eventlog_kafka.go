package archive

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/YansIlinta/X-Plore/api"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

type KafkaConfig struct {
	Brokers    []string
	Topic      string
	Partitions int
}

type kafkaDelivery struct {
	generation            uint64
	acknowledged, fetched int64
}

// KafkaEventLog 使用静态分区分配。跨进程的持久写隔离由HistoryStore generation提供；
// 本地map只阻止同进程内的旧调用，不能充当跨进程fence。
type KafkaEventLog struct {
	config  KafkaConfig
	client  *kgo.Client
	topicID [16]byte
	mu      sync.Mutex
	state   map[checkpointKey]kafkaDelivery
}

func NewKafkaEventLog(ctx context.Context, config KafkaConfig) (*KafkaEventLog, error) {
	if len(config.Brokers) == 0 || config.Topic == "" || config.Partitions < 1 {
		return nil, failure(api.CodeInvalidConfig, "invalid Kafka configuration")
	}
	client, err := kgo.NewClient(
		kgo.SeedBrokers(config.Brokers...),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.RecordPartitioner(kgo.ManualPartitioner()),
		kgo.MaxBufferedRecords(maxPipelineEvents),
		kgo.MaxBufferedBytes(maxPipelineBytes),
		kgo.ProducerBatchMaxBytes(maxPipelineBytes),
	)
	if err != nil {
		return nil, err
	}
	log := &KafkaEventLog{config: config, client: client, state: map[checkpointKey]kafkaDelivery{}}
	if err := log.checkMetadata(ctx); err != nil {
		client.Close()
		return nil, err
	}
	return log, nil
}

func (k *KafkaEventLog) checkMetadata(ctx context.Context) error {
	topic := k.config.Topic
	response, err := k.client.Request(ctx, &kmsg.MetadataRequest{
		Topics:                 []kmsg.MetadataRequestTopic{{Topic: &topic}},
		AllowAutoTopicCreation: false,
	})
	if err != nil {
		return err
	}
	metadata, ok := response.(*kmsg.MetadataResponse)
	if !ok || len(metadata.Topics) != 1 || metadata.Topics[0].Topic == nil || *metadata.Topics[0].Topic != topic {
		return failure(api.CodeUnavailable, "Kafka topic metadata missing")
	}
	if err := kerr.ErrorForCode(metadata.Topics[0].ErrorCode); err != nil {
		return err
	}
	if len(metadata.Topics[0].Partitions) != k.config.Partitions {
		return failure(api.CodeConflict, "Kafka topic partition count differs from fixed mapping")
	}
	k.mu.Lock()
	k.topicID = metadata.Topics[0].TopicID
	k.mu.Unlock()
	return nil
}

func (k *KafkaEventLog) Close() error {
	k.client.Close()
	return nil
}

func (k *KafkaEventLog) Produce(ctx context.Context, source Source, events []api.Event) ([]SourcePosition, error) {
	partition, err := k.partition(source)
	if err != nil {
		return nil, err
	}
	if len(events) > maxPipelineEvents {
		return nil, failure(api.CodeBusy, "Kafka batch exceeds event limit")
	}
	if err := k.checkMetadata(ctx); err != nil {
		return nil, err
	}
	records := make([]*kgo.Record, len(events))
	used := 0
	for i := range events {
		wire, err := EventBytes(events[i])
		if err != nil {
			return nil, err
		}
		used += len(wire)
		if used > maxPipelineBytes {
			return nil, failure(api.CodeBusy, "Kafka batch exceeds byte limit")
		}
		records[i] = &kgo.Record{Topic: k.config.Topic, Partition: partition, Key: []byte(events[i].Room), Value: wire}
	}
	results := k.client.ProduceSync(ctx, records...)
	if err := results.FirstErr(); err != nil {
		return nil, err
	}
	positions := make([]SourcePosition, len(records))
	for i, record := range records {
		positions[i] = kafkaPosition(source, record.Offset+1)
	}
	return positions, nil
}

func (k *KafkaEventLog) Assign(ctx context.Context, assignment Assignment) (SourcePosition, error) {
	partition, err := k.partition(assignment.Source)
	if err != nil {
		return SourcePosition{}, err
	}
	offset, err := k.fetchOffset(ctx, assignment.Consumer, partition)
	if err != nil {
		return SourcePosition{}, err
	}
	key := checkpointKey{Consumer: assignment.Consumer, Source: assignment.Source}
	k.mu.Lock()
	defer k.mu.Unlock()
	current, ok := k.state[key]
	if ok && assignment.Generation < current.generation {
		return SourcePosition{}, failure(api.CodeConflict, "stale consumer generation")
	}
	k.state[key] = kafkaDelivery{generation: assignment.Generation, acknowledged: offset, fetched: offset}
	return kafkaPosition(assignment.Source, offset), nil
}

func (k *KafkaEventLog) Fetch(ctx context.Context, assignment Assignment, after SourcePosition, maxBytes int) ([]Record, error) {
	partition, err := k.partition(assignment.Source)
	if err != nil {
		return nil, err
	}
	offset, err := kafkaOffset(assignment.Source, after)
	if err != nil {
		return nil, err
	}
	if maxBytes < 1 || maxBytes > maxPipelineBytes {
		return nil, failure(api.CodeInvalidConfig, "invalid Kafka fetch byte limit")
	}
	key := checkpointKey{Consumer: assignment.Consumer, Source: assignment.Source}
	k.mu.Lock()
	state, ok := k.state[key]
	if !ok || state.generation != assignment.Generation {
		k.mu.Unlock()
		return nil, failure(api.CodeConflict, "consumer generation not assigned")
	}
	if offset < state.acknowledged || offset > state.fetched {
		k.mu.Unlock()
		return nil, failure(api.CodeConflict, "fetch must continue fetched prefix")
	}
	k.mu.Unlock()

	consumer, err := kgo.NewClient(
		kgo.SeedBrokers(k.config.Brokers...),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{k.config.Topic: {partition: kgo.NewOffset().At(offset)}}),
		kgo.ConsumeResetOffset(kgo.NoResetOffset()),
		kgo.FetchIsolationLevel(kgo.ReadCommitted()),
		kgo.FetchMaxBytes(int32(maxBytes)),
		kgo.FetchMaxPartitionBytes(int32(maxBytes)),
		kgo.MaxConcurrentFetches(0),
		kgo.BrokerMaxReadBytes(int32(maxBytes+(64<<10))),
	)
	if err != nil {
		return nil, err
	}
	defer consumer.Close()
	pollCtx, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	defer cancel()
	fetches := consumer.PollRecords(pollCtx, maxPipelineEvents)
	if errs := fetches.Errors(); len(errs) != 0 {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if len(errs) == 1 && errors.Is(errs[0].Err, context.DeadlineExceeded) {
			return nil, nil
		}
		return nil, errs[0].Err
	}
	out := make([]Record, 0, fetches.NumRecords())
	used := 0
	for iter := fetches.RecordIter(); !iter.Done(); {
		record := iter.Next()
		if record.Offset != offset+int64(len(out)) {
			return nil, failure(api.CodeExpired, "Kafka source offset was truncated or skipped")
		}
		if used+len(record.Value) > maxBytes {
			if len(out) == 0 {
				return nil, failure(api.CodeBusy, "next Kafka event exceeds fetch byte limit")
			}
			break
		}
		event, err := decodeKafkaEvent(record, partition, k.config.Partitions)
		if err != nil {
			return nil, err
		}
		out = append(out, Record{Position: kafkaPosition(assignment.Source, record.Offset+1), Event: event})
		used += len(record.Value)
	}
	if len(out) != 0 {
		k.mu.Lock()
		state = k.state[key]
		if state.generation != assignment.Generation {
			k.mu.Unlock()
			return nil, failure(api.CodeConflict, "stale consumer generation")
		}
		state.fetched = offset + int64(len(out))
		k.state[key] = state
		k.mu.Unlock()
	}
	return out, nil
}

func (k *KafkaEventLog) Ack(ctx context.Context, assignment Assignment, through SourcePosition) error {
	partition, err := k.partition(assignment.Source)
	if err != nil {
		return err
	}
	offset, err := kafkaOffset(assignment.Source, through)
	if err != nil {
		return err
	}
	key := checkpointKey{Consumer: assignment.Consumer, Source: assignment.Source}
	k.mu.Lock()
	state, ok := k.state[key]
	if !ok || state.generation != assignment.Generation {
		k.mu.Unlock()
		return failure(api.CodeConflict, "consumer generation not assigned")
	}
	if offset < state.acknowledged || offset > state.fetched {
		k.mu.Unlock()
		return failure(api.CodeConflict, "ack outside fetched contiguous prefix")
	}
	k.mu.Unlock()

	request := kmsg.NewPtrOffsetCommitRequest()
	request.Group = assignment.Consumer
	part := kmsg.NewOffsetCommitRequestTopicPartition()
	part.Partition, part.Offset = partition, offset
	k.mu.Lock()
	topicID := k.topicID
	k.mu.Unlock()
	request.Topics = []kmsg.OffsetCommitRequestTopic{{Topic: k.config.Topic, TopicID: topicID, Partitions: []kmsg.OffsetCommitRequestTopicPartition{part}}}
	response, err := request.RequestWith(ctx, k.client)
	if err != nil {
		return err
	}
	if len(response.Topics) != 1 || len(response.Topics[0].Partitions) != 1 {
		return failure(api.CodeUnavailable, "Kafka offset commit response missing")
	}
	if err := kerr.ErrorForCode(response.Topics[0].Partitions[0].ErrorCode); err != nil {
		return err
	}
	k.mu.Lock()
	state = k.state[key]
	if state.generation != assignment.Generation {
		k.mu.Unlock()
		return failure(api.CodeConflict, "stale consumer generation")
	}
	state.acknowledged = offset
	k.state[key] = state
	k.mu.Unlock()
	return nil
}

func (k *KafkaEventLog) fetchOffset(ctx context.Context, group string, partition int32) (int64, error) {
	request := kmsg.NewPtrOffsetFetchRequest()
	request.Group = group
	request.RequireStable = true
	request.Topics = []kmsg.OffsetFetchRequestTopic{{Topic: k.config.Topic, Partitions: []int32{partition}}}
	fetchGroup := kmsg.NewOffsetFetchRequestGroup()
	fetchGroup.Group = group
	k.mu.Lock()
	topicID := k.topicID
	k.mu.Unlock()
	fetchGroup.Topics = []kmsg.OffsetFetchRequestGroupTopic{{Topic: k.config.Topic, TopicID: topicID, Partitions: []int32{partition}}}
	request.Groups = []kmsg.OffsetFetchRequestGroup{fetchGroup}
	response, err := request.RequestWith(ctx, k.client)
	if err != nil {
		return 0, err
	}
	if response.Version <= 7 {
		if err := kerr.ErrorForCode(response.ErrorCode); err != nil {
			return 0, err
		}
		if len(response.Topics) != 1 || len(response.Topics[0].Partitions) != 1 {
			return 0, failure(api.CodeUnavailable, "Kafka offset fetch response missing")
		}
		part := response.Topics[0].Partitions[0]
		if err := kerr.ErrorForCode(part.ErrorCode); err != nil {
			return 0, err
		}
		if part.Offset < 0 {
			return 0, nil
		}
		return part.Offset, nil
	}
	if len(response.Groups) != 1 || len(response.Groups[0].Topics) != 1 || len(response.Groups[0].Topics[0].Partitions) != 1 {
		return 0, failure(api.CodeUnavailable, "Kafka offset fetch response missing")
	}
	if err := kerr.ErrorForCode(response.Groups[0].ErrorCode); err != nil {
		return 0, err
	}
	part := response.Groups[0].Topics[0].Partitions[0]
	if err := kerr.ErrorForCode(part.ErrorCode); err != nil {
		return 0, err
	}
	if part.Offset < 0 {
		return 0, nil
	}
	return part.Offset, nil
}

func (k *KafkaEventLog) partition(source Source) (int32, error) {
	if source.Engine != "kafka" || source.Stream != k.config.Topic {
		return 0, failure(api.CodeConflict, "Kafka source does not match configured topic")
	}
	partition, err := strconv.Atoi(source.Shard)
	if err != nil || partition < 0 || partition >= k.config.Partitions {
		return 0, failure(api.CodeConflict, "invalid Kafka partition")
	}
	return int32(partition), nil
}

func kafkaPosition(source Source, offset int64) SourcePosition {
	if offset == 0 {
		return Position(source, "")
	}
	return Position(source, strconv.FormatInt(offset, 10))
}

func kafkaOffset(source Source, position SourcePosition) (int64, error) {
	if position.Source() != source {
		return 0, failure(api.CodeConflict, "position source mismatch")
	}
	if position.Token == "" {
		return 0, nil
	}
	offset, err := strconv.ParseInt(position.Token, 10, 64)
	if err != nil || offset < 0 {
		return 0, failure(api.CodeConflict, "invalid Kafka offset")
	}
	return offset, nil
}

func decodeKafkaEvent(record *kgo.Record, partition int32, partitions int) (api.Event, error) {
	var event api.Event
	if err := json.Unmarshal(record.Value, &event); err != nil {
		return api.Event{}, fmt.Errorf("Kafka event at offset %d: %w", record.Offset, err)
	}
	if string(record.Key) != event.Room || roomPartition(event.Room, partitions) != int(partition) {
		return api.Event{}, failure(api.CodeConflict, fmt.Sprintf("Kafka event at offset %d has invalid key or partition", record.Offset))
	}
	return event, nil
}

var _ EventLog = (*KafkaEventLog)(nil)
