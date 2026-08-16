package main

import (
	"context"
	"encoding/json"
	"log"
	"time"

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
)

func main() {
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
		message, err := reader.ReadMessage(context.Background())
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

		err = notificationretry.Do(
			context.Background(),
			retryConfig,
			func() error {
				return dispatcher.Dispatch(context.Background(), event)
			},
		)

		if err != nil {
			log.Printf(
				"notification failed after %d attempts: id=%s error=%v",
				retryConfig.MaxAttempts,
				event.NotificationID,
				err,
			)

			if dlqErr := dlqPublisher.Publish(
				context.Background(),
				event,
			); dlqErr != nil {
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

		log.Printf(
			"notification processed successfully: id=%s",
			event.NotificationID,
		)
	}
}
