package provider

import (
	"context"

	notificationevents "github.com/Aditya7880900936/notification-system/internal/events"
)

type EmailProvider interface {
	Send(ctx context.Context, event notificationevents.NotificationEvent) error
}
