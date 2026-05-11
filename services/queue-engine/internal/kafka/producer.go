package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/rs/zerolog/log"
	kafkago "github.com/segmentio/kafka-go"
)

type Event struct {
	SchemaVersion string          `json:"schemaVersion"`
	Type          string          `json:"type"`
	TenantID      string          `json:"tenantId"`
	BranchID      string          `json:"branchId"`
	QueueID       string          `json:"queueId"`
	TokenID       string          `json:"tokenId"`
	Payload       json.RawMessage `json:"payload"`
	Timestamp     time.Time       `json:"timestamp"`
	TraceID       string          `json:"traceId"`
}

type Producer struct {
	writer *kafkago.Writer
}

func NewProducer(brokers []string) *Producer {
	return &Producer{
		writer: &kafkago.Writer{
			Addr:         kafkago.TCP(brokers...),
			Topic:        "qms.tokens",
			Balancer:     &kafkago.Hash{},
			BatchTimeout: 10 * time.Millisecond,
			RequiredAcks: kafkago.RequireOne,
			Async:        false,
			ErrorLogger: kafkago.LoggerFunc(func(msg string, args ...interface{}) {
				log.Error().Msgf("kafka: "+msg, args...)
			}),
		},
	}
}

func (p *Producer) Publish(ctx context.Context, evt Event) error {
	if evt.TraceID == "" {
		evt.TraceID = uuid.New().String()
	}
	evt.SchemaVersion = "1.0"
	evt.Timestamp = time.Now()

	body, err := json.Marshal(evt)
	if err != nil {
		return fmt.Errorf("marshal event: %w", err)
	}

	msg := kafkago.Message{
		Key:   []byte(evt.BranchID),
		Value: body,
	}

	backoff := 100 * time.Millisecond
	for attempt := 0; attempt < 5; attempt++ {
		err = p.writer.WriteMessages(ctx, msg)
		if err == nil {
			return nil
		}
		log.Warn().Err(err).Int("attempt", attempt+1).Str("type", evt.Type).Msg("kafka write failed, retrying")
		time.Sleep(backoff)
		backoff *= 2
	}
	return fmt.Errorf("kafka publish failed after retries: %w", err)
}

func (p *Producer) Close() error {
	return p.writer.Close()
}
