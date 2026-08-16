package main

import (
	"context"
	"encoding/json"
	"log"
	"time"

	notificationv1 "github.com/Aditya7880900936/notification-system/gen/notification/v1"
	notificationdb "github.com/Aditya7880900936/notification-system/internal/db"
	"github.com/Aditya7880900936/notification-system/internal/dlq"
	notificationevents "github.com/Aditya7880900936/notification-system/internal/events"
	notification "github.com/Aditya7880900936/notification-system/internal/notification"
	notificationretry "github.com/Aditya7880900936/notification-system/internal/retry"
	"github.com/segmentio/kafka-go"
)

const (
	broker   = "localhost:9092"
	topic    = "notifications"
	group    = "notification-workers"
	dlqTopic = "notifications.dlq"

	databaseURL = "postgres://notification:notification@localhost:5432/notifications"
)

func main() {
	ctx := context.Background()

	// PostgreSQL connection.
	database, err := notificationdb.NewPostgres(ctx, databaseURL)
	if err != nil {
		log.Fatalf("failed to connect to postgres: %v", err)
	}
	defer database.Close()

	repo := notificationdb.NewNotificationRepository(database)

	// Kafka consumer.
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{broker},
		Topic:   topic,
		GroupID: group,
	})
	defer reader.Close()

	dispatcher := notification.NewDispatcher()

	dlqPublisher := dlq.NewPublisher(broker, dlqTopic)
	defer dlqPublisher.Close()

	retryConfig := notificationretry.Config{
		MaxAttempts:  3,
		InitialDelay: 1 * time.Second,
	}

	log.Println("Notification worker started")

	for {
		message, err := reader.ReadMessage(ctx)
		if err != nil {
			log.Printf("failed to read Kafka message: %v", err)
			continue
		}

		var event notificationevents.NotificationEvent

		if err := json.Unmarshal(message.Value, &event); err != nil {
			log.Printf("failed to decode notification event: %v", err)
			continue
		}

		log.Printf(
			"received notification: id=%s recipient=%s template=%s priority=%d channels=%v",
			event.NotificationID,
			event.RecipientID,
			event.TemplateID,
			event.Priority,
			event.Channels,
		)

		// Mark notification as processing.
		if err := repo.UpdateStatus(
			ctx,
			event.NotificationID,
			int32(notificationv1.NotificationStatus_PROCESSING),
			nil,
		); err != nil {
			log.Printf(
				"failed to update notification status to PROCESSING: id=%s error=%v",
				event.NotificationID,
				err,
			)
		}

		err = notificationretry.Do(
			ctx,
			retryConfig,
			func() error {
				if err := repo.IncrementAttempts(
					ctx,
					event.NotificationID,
				); err != nil {
					log.Printf(
						"failed to increment attempts: id=%s error=%v",
						event.NotificationID,
						err,
					)
				}

				return dispatcher.Dispatch(ctx, event)
			},
		)

		if err != nil {
			log.Printf(
				"notification failed after %d attempts: id=%s error=%v",
				retryConfig.MaxAttempts,
				event.NotificationID,
				err,
			)

			errorMessage := err.Error()

			if dbErr := repo.UpdateStatus(
				ctx,
				event.NotificationID,
				int32(notificationv1.NotificationStatus_FAILED),
				&errorMessage,
			); dbErr != nil {
				log.Printf(
					"failed to update notification status to FAILED: id=%s error=%v",
					event.NotificationID,
					dbErr,
				)
			}

			if dlqErr := dlqPublisher.Publish(ctx, event); dlqErr != nil {
				log.Printf(
					"failed to publish notification to DLQ: id=%s error=%v",
					event.NotificationID,
					dlqErr,
				)
				continue
			}

			log.Printf(
				"notification moved to DLQ: id=%s",
				event.NotificationID,
			)

			continue
		}

		// Notification successfully processed.
		if err := repo.UpdateStatus(
			ctx,
			event.NotificationID,
			int32(notificationv1.NotificationStatus_SENT),
			nil,
		); err != nil {
			log.Printf(
				"failed to update notification status to SENT: id=%s error=%v",
				event.NotificationID,
				err,
			)
			continue
		}

		log.Printf(
			"notification processed successfully: id=%s",
			event.NotificationID,
		)
	}
}
