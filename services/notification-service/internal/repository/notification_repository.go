package repository

import (
	"context"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

type NotificationRepository struct {
	db *pgxpool.Pool
}

func NewNotificationRepository(db *pgxpool.Pool) *NotificationRepository {
	return &NotificationRepository{db: db}
}

func (r *NotificationRepository) AlreadySent(ctx context.Context, tokenID uuid.UUID, eventType, channel string) (bool, error) {
	var count int
	err := r.db.QueryRow(ctx,
		`SELECT COUNT(*) FROM notification_log WHERE token_id=$1 AND event_type=$2 AND channel=$3 AND status='SENT'`,
		tokenID, eventType, channel).Scan(&count)
	return count > 0, err
}

func (r *NotificationRepository) IsOptedIn(ctx context.Context, customerRef, tenantID, channel string) (bool, error) {
	var count int
	err := r.db.QueryRow(ctx,
		`SELECT COUNT(*) FROM notification_preferences
		 WHERE customer_ref=$1 AND tenant_id=$2::uuid AND channel=$3 AND opted_in=false`,
		customerRef, tenantID, channel).Scan(&count)
	return count == 0, err
}

type LogEntry struct {
	TokenID   uuid.UUID
	EventType string
	Channel   string
	Recipient string
	Status    string
	Provider  string
	Attempts  int
	LastError string
	SentAt    *time.Time
}

func (r *NotificationRepository) Upsert(ctx context.Context, e LogEntry) error {
	_, err := r.db.Exec(ctx, `
		INSERT INTO notification_log (token_id, event_type, channel, recipient, status, provider, attempts, last_error, sent_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
		ON CONFLICT (token_id, event_type, channel)
		DO UPDATE SET status=$5, provider=$6, attempts=$7, last_error=$8, sent_at=$9`,
		e.TokenID, e.EventType, e.Channel, e.Recipient, e.Status, e.Provider, e.Attempts, e.LastError, e.SentAt)
	return err
}
