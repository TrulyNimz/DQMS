package consumer

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"time"

	"github.com/dqms/notification-service/internal/provider"
	"github.com/dqms/notification-service/internal/repository"
	"github.com/dqms/notification-service/internal/template"
	"github.com/google/uuid"
	"github.com/rs/zerolog/log"
	kafkago "github.com/segmentio/kafka-go"
)

type KafkaEvent struct {
	Type      string          `json:"type"`
	TenantID  string          `json:"tenantId"`
	BranchID  string          `json:"branchId"`
	QueueID   string          `json:"queueId"`
	TokenID   string          `json:"tokenId"`
	Payload   json.RawMessage `json:"payload"`
	Timestamp time.Time       `json:"timestamp"`
	TraceID   string          `json:"traceId"`
}

type Consumer struct {
	reader    *kafkago.Reader
	smsP      provider.SMSProvider
	tmpl      *template.Engine
	notifRepo *repository.NotificationRepository
}

func New(brokers []string, topic, groupID string, p provider.SMSProvider, tmpl *template.Engine, repo *repository.NotificationRepository) *Consumer {
	return &Consumer{
		reader: kafkago.NewReader(kafkago.ReaderConfig{
			Brokers:  brokers,
			Topic:    topic,
			GroupID:  groupID,
			MinBytes: 10e3,
			MaxBytes: 10e6,
		}),
		smsP:      p,
		tmpl:      tmpl,
		notifRepo: repo,
	}
}

func (c *Consumer) Run(ctx context.Context) {
	for {
		msg, err := c.reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			log.Error().Err(err).Msg("kafka fetch error")
			continue
		}

		if err := c.process(ctx, msg); err != nil {
			log.Error().Err(err).Msg("message processing failed — committing anyway")
		}

		if err := c.reader.CommitMessages(ctx, msg); err != nil {
			log.Error().Err(err).Msg("kafka commit failed")
		}
	}
}

func (c *Consumer) process(ctx context.Context, msg kafkago.Message) error {
	var evt KafkaEvent
	if err := json.Unmarshal(msg.Value, &evt); err != nil {
		return fmt.Errorf("unmarshal: %w", err)
	}

	if !isSMSEvent(evt.Type) {
		return nil
	}

	tokenID, err := uuid.Parse(evt.TokenID)
	if err != nil {
		return nil
	}

	sent, _ := c.notifRepo.AlreadySent(ctx, tokenID, evt.Type, "SMS")
	if sent {
		return nil
	}

	var payload map[string]interface{}
	json.Unmarshal(evt.Payload, &payload)
	phone, _ := payload["phone"].(string)
	if phone == "" {
		return nil
	}

	optedIn, _ := c.notifRepo.IsOptedIn(ctx, hashPhone(phone), evt.TenantID, "SMS")
	if !optedIn {
		return nil
	}

	body, err := c.tmpl.Render(evt.Type, "SMS", "en", evt.TenantID, payload)
	if err != nil {
		return fmt.Errorf("template: %w", err)
	}

	var sendErr error
	for attempt := 1; attempt <= 3; attempt++ {
		sendErr = c.smsP.Send(ctx, provider.SMSMessage{
			To:       phone,
			Body:     body,
			TenantID: evt.TenantID,
			TraceID:  evt.TraceID,
		})
		if sendErr == nil {
			break
		}
		log.Warn().Err(sendErr).Int("attempt", attempt).Msg("SMS send failed")
		time.Sleep(time.Duration(attempt*attempt) * time.Second)
	}

	now := time.Now()
	entry := repository.LogEntry{
		TokenID: tokenID, EventType: evt.Type, Channel: "SMS",
		Recipient: hashPhone(phone), Provider: c.smsP.Name(),
		Attempts: 3,
	}
	if sendErr == nil {
		entry.Status = "SENT"
		entry.SentAt = &now
		entry.Attempts = 1
	} else {
		entry.Status = "FAILED"
		entry.LastError = sendErr.Error()
	}
	c.notifRepo.Upsert(ctx, entry)
	return sendErr
}

func isSMSEvent(t string) bool {
	switch t {
	case "TOKEN_ISSUED", "TOKEN_CALLED", "TOKEN_NO_SHOW", "TOKEN_ALMOST_READY":
		return true
	}
	return false
}

func hashPhone(phone string) string {
	return fmt.Sprintf("%x", sha256.Sum256([]byte(phone)))[:16]
}
