package db

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	notificationevents "github.com/Aditya7880900936/notification-system/internal/events"
	"github.com/google/uuid"
)

type NotificationRepository struct {
	db *Postgres
}

func NewNotificationRepository(db *Postgres) *NotificationRepository {
	return &NotificationRepository{
		db: db,
	}
}

func (r *NotificationRepository) Create(
	ctx context.Context,
	event notificationevents.NotificationEvent,
	status int32,
) error {
	variables, err := json.Marshal(event.Variables)
	if err != nil {
		return fmt.Errorf("marshal variables: %w", err)
	}

	channels, err := json.Marshal(event.Channels)
	if err != nil {
		return fmt.Errorf("marshal channels: %w", err)
	}

	var scheduledAt *time.Time

	if event.ScheduledAt != "" {
		t, err := time.Parse(time.RFC3339, event.ScheduledAt)
		if err != nil {
			return fmt.Errorf("parse scheduled_at: %w", err)
		}

		scheduledAt = &t
	}

	_, err = r.db.Pool.Exec(
		ctx,
		`
		INSERT INTO notifications (
			id,
			recipient_id,
			template_id,
			variables,
			channels,
			priority,
			status,
			scheduled_at
		)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
		`,
		uuid.MustParse(event.NotificationID),
		event.RecipientID,
		event.TemplateID,
		variables,
		channels,
		event.Priority,
		status,
		scheduledAt,
	)

	if err != nil {
		return fmt.Errorf("create notification: %w", err)
	}

	return nil
}

func (r *NotificationRepository) UpdateStatus(
	ctx context.Context,
	id string,
	status int32,
	errMessage *string,
) error {
	_, err := r.db.Pool.Exec(
		ctx,
		`
		UPDATE notifications
		SET
			status = $1,
			error_message = $2,
			updated_at = NOW()
		WHERE id = $3
		`,
		status,
		errMessage,
		uuid.MustParse(id),
	)

	if err != nil {
		return fmt.Errorf("update notification status: %w", err)
	}

	return nil
}

func (r *NotificationRepository) IncrementAttempts(
	ctx context.Context,
	id string,
) error {
	_, err := r.db.Pool.Exec(
		ctx,
		`
		UPDATE notifications
		SET
			attempts = attempts + 1,
			updated_at = NOW()
		WHERE id = $1
		`,
		uuid.MustParse(id),
	)

	if err != nil {
		return fmt.Errorf("increment notification attempts: %w", err)
	}

	return nil
}
