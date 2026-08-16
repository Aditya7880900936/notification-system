package graph

import (
	notificationdb "github.com/Aditya7880900936/notification-system/internal/db"
	notificationkafka "github.com/Aditya7880900936/notification-system/internal/kafka"
)

type Resolver struct {
	DB       *notificationdb.NotificationRepository
	Producer *notificationkafka.Producer
}