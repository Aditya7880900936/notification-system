package notification

import (
	"context"
	"log"

	notificationevents "github.com/Aditya7880900936/notification-system/internal/events"
	notificationprovider "github.com/Aditya7880900936/notification-system/internal/provider"
)

type EmailChannel struct {
	provider notificationprovider.EmailProvider
}

func NewEmailChannel(provider notificationprovider.EmailProvider) *EmailChannel {
	return &EmailChannel{
		provider: provider,
	}
}

func (e *EmailChannel) Send(
	ctx context.Context,
	event notificationevents.NotificationEvent,
) error {
	log.Printf(
		"[EMAIL] processing notification: id=%s recipient=%s template=%s",
		event.NotificationID,
		event.RecipientID,
		event.TemplateID,
	)

	return e.provider.Send(ctx, event)
}
