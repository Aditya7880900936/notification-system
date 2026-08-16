package notification

import (
	"context"

	notificationevents "github.com/Aditya7880900936/notification-system/internal/events"
)

type Channel interface {
	Send(ctx context.Context, event notificationevents.NotificationEvent) error
}
