package main

import (
	"context"
	"encoding/json"
	"log"

	notificationevents "github.com/Aditya7880900936/notification-system/internal/events"
	notification "github.com/Aditya7880900936/notification-system/internal/notification"
	"github.com/segmentio/kafka-go"
)

const (
	broker = "localhost:9092"
	topic  = "notifications"
	group  = "notification-workers"
)

func main() {
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{broker},
		Topic:   topic,
		GroupID: group,
	})

	defer reader.Close()

	dispatcher := notification.NewDispatcher()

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

		if err := dispatcher.Dispatch(context.Background(), event); err != nil {
			log.Printf(
				"failed to dispatch notification id=%s: %v",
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
