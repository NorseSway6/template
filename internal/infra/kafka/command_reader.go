package kafka

import (
	"context"
	"fmt"
	"net"
	"strconv"
	"time"

	"github.com/segmentio/kafka-go"
)

const commandLagQueryTimeout = 5 * time.Second

type commandLagClient interface {
	Metadata(ctx context.Context, request *kafka.MetadataRequest) (*kafka.MetadataResponse, error)
	FindCoordinator(ctx context.Context, request *kafka.FindCoordinatorRequest) (*kafka.FindCoordinatorResponse, error)
	OffsetFetch(ctx context.Context, request *kafka.OffsetFetchRequest) (*kafka.OffsetFetchResponse, error)
	ListOffsets(ctx context.Context, request *kafka.ListOffsetsRequest) (*kafka.ListOffsetsResponse, error)
}

// CommandReader представляет обертку над kafka.Reader, которая добавляет возможность вычислять отставание группы потребителей по сравнению с последними сообщениями в топике.
type CommandReader struct {
	reader      *kafka.Reader
	client      commandLagClient
	topic       string
	groupID     string
	startOffset int64
}

// leaderOffsets используется для группировки запросов на получение смещений по лидерам партиций.
type leaderOffsets struct {
	addr     net.Addr
	requests []kafka.OffsetRequest
}

func (r *CommandReader) FetchMessage(ctx context.Context) (kafka.Message, error) {
	return r.reader.FetchMessage(ctx)
}

func (r *CommandReader) CommitMessages(ctx context.Context, messages ...kafka.Message) error {
	return r.reader.CommitMessages(ctx, messages...)
}

func (r *CommandReader) Stats() kafka.ReaderStats {
	return r.reader.Stats()
}

func (r *CommandReader) Close() error {
	return r.reader.Close()
}

// GroupLag возвращает отставание группы потребителей по сравнению с последними сообщениями в топике.
func (r *CommandReader) GroupLag(ctx context.Context) (int64, error) {
	ctx, cancel := context.WithTimeout(ctx, commandLagQueryTimeout)
	defer cancel()

	partitions, err := r.topicPartitions(ctx)
	if err != nil {
		return 0, err
	}
	if len(partitions) == 0 {
		return 0, nil
	}

	committedOffsets, err := r.committedOffsets(ctx, partitions)
	if err != nil {
		return 0, err
	}
	logOffsets, err := r.logOffsets(ctx, partitions)
	if err != nil {
		return 0, err
	}
	return calculateGroupLag(r.topic, r.startOffset, partitions, committedOffsets, logOffsets)
}

// topicPartitions возвращает список партиций топика, к которому подключен CommandReader.
func (r *CommandReader) topicPartitions(ctx context.Context) ([]kafka.Partition, error) {
	metadata, err := r.client.Metadata(ctx, &kafka.MetadataRequest{Topics: []string{r.topic}})
	if err != nil {
		return nil, fmt.Errorf("get metadata for topic %q: %w", r.topic, err)
	}
	topic, ok := findTopic(metadata.Topics, r.topic)
	if !ok {
		return nil, fmt.Errorf("topic %q missing from Kafka metadata", r.topic)
	}
	if topic.Error != nil {
		return nil, fmt.Errorf("read metadata for topic %q: %w", r.topic, topic.Error)
	}
	for _, partition := range topic.Partitions {
		if partition.Error != nil {
			return nil, fmt.Errorf("read metadata for topic %q partition %d: %w",
				r.topic, partition.ID, partition.Error)
		}
	}
	return topic.Partitions, nil
}

// committedOffsets возвращает карту, где ключом является идентификатор партиции, а значением - последний зафиксированный смещение для группы потребителей.
func (r *CommandReader) committedOffsets(ctx context.Context, partitions []kafka.Partition) (map[int]int64, error) {
	partitionIDs := make([]int, 0, len(partitions))
	for _, partition := range partitions {
		partitionIDs = append(partitionIDs, partition.ID)
	}
	coordinator, err := r.client.FindCoordinator(ctx, &kafka.FindCoordinatorRequest{
		Key:     r.groupID,
		KeyType: kafka.CoordinatorKeyTypeConsumer,
	})
	if err != nil {
		return nil, fmt.Errorf("find coordinator for consumer group %q: %w", r.groupID, err)
	}
	if coordinator.Error != nil {
		return nil, fmt.Errorf("find coordinator for consumer group %q: %w", r.groupID, coordinator.Error)
	}
	if coordinator.Coordinator == nil {
		return nil, fmt.Errorf("find coordinator for consumer group %q: no coordinator returned", r.groupID)
	}
	coordinatorAddr := brokerAddress(coordinator.Coordinator.Host, coordinator.Coordinator.Port)

	committed, err := r.client.OffsetFetch(ctx, &kafka.OffsetFetchRequest{
		Addr:    coordinatorAddr,
		GroupID: r.groupID,
		Topics:  map[string][]int{r.topic: partitionIDs},
	})
	if err != nil {
		return nil, fmt.Errorf("fetch committed offsets for consumer group %q: %w", r.groupID, err)
	}
	if committed.Error != nil {
		return nil, fmt.Errorf("fetch committed offsets for consumer group %q: %w", r.groupID, committed.Error)
	}
	committedOffsets := make(map[int]int64, len(partitionIDs))
	for _, offset := range committed.Topics[r.topic] {
		if offset.Error != nil {
			return nil, fmt.Errorf("fetch committed offset for topic %q partition %d: %w",
				r.topic, offset.Partition, offset.Error)
		}
		committedOffsets[offset.Partition] = offset.CommittedOffset
	}
	return committedOffsets, nil
}

// LongOffsets возвращает мапу, где ключом является идентификатор партиции, а значением - структура PartitionOffsets, содержащая информацию о первом и последнем смещении в логах Kafka для каждой партиции.
func (r *CommandReader) logOffsets(ctx context.Context, partitions []kafka.Partition) (map[int]kafka.PartitionOffsets, error) {
	requestsByLeader := make(map[string]*leaderOffsets)
	for _, partition := range partitions {
		if partition.Leader.Host == "" || partition.Leader.Port <= 0 {
			return nil, fmt.Errorf("topic %q partition %d has no Kafka leader", r.topic, partition.ID)
		}
		address := net.JoinHostPort(partition.Leader.Host, strconv.Itoa(partition.Leader.Port))
		group := requestsByLeader[address]
		if group == nil {
			group = &leaderOffsets{addr: kafka.TCP(address)}
			requestsByLeader[address] = group
		}
		group.requests = append(group.requests,
			kafka.FirstOffsetOf(partition.ID),
			kafka.LastOffsetOf(partition.ID),
		)
	}

	offsets := make(map[int]kafka.PartitionOffsets, len(partitions))
	for address, group := range requestsByLeader {
		response, err := r.client.ListOffsets(ctx, &kafka.ListOffsetsRequest{
			Addr:   group.addr,
			Topics: map[string][]kafka.OffsetRequest{r.topic: group.requests},
		})
		if err != nil {
			return nil, fmt.Errorf("read log offsets for topic %q from %s: %w", r.topic, address, err)
		}
		for _, offset := range response.Topics[r.topic] {
			if offset.Error != nil {
				return nil, fmt.Errorf("read log offsets for topic %q partition %d: %w",
					r.topic, offset.Partition, offset.Error)
			}
			offsets[offset.Partition] = offset
		}
	}
	return offsets, nil
}

// calculateGroupLag вычисляет отставание группы потребителей по сравнению с последними сообщениями в топике.
func calculateGroupLag(
	topic string,
	startOffset int64,
	partitions []kafka.Partition,
	committedOffsets map[int]int64,
	logOffsets map[int]kafka.PartitionOffsets,
) (int64, error) {
	var lag int64
	for _, partition := range partitions {
		offset, ok := logOffsets[partition.ID]
		if !ok {
			return 0, fmt.Errorf("log offsets missing for topic %q partition %d", topic, partition.ID)
		}
		committedOffset, ok := committedOffsets[partition.ID]
		if !ok || committedOffset < 0 {
			if startOffset == kafka.LastOffset {
				committedOffset = offset.LastOffset
			} else {
				committedOffset = offset.FirstOffset
			}
		}
		if offset.LastOffset > committedOffset {
			lag += offset.LastOffset - committedOffset
		}
	}
	return lag, nil
}

// findTopic ищет топик по имени в списке топиков и возвращает его, если найден.
func findTopic(topics []kafka.Topic, name string) (kafka.Topic, bool) {
	for _, topic := range topics {
		if topic.Name == name {
			return topic, true
		}
	}
	return kafka.Topic{}, false
}

// brokerAddress формирует адрес брокера Kafka в формате net.Addr на основе хоста и порта.
func brokerAddress(host string, port int) net.Addr {
	return kafka.TCP(net.JoinHostPort(host, strconv.Itoa(port)))
}
