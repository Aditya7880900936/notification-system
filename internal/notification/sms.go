package notification

import (
	"context"
	"log"

	notificationevents "github.com/Aditya7880900936/notification-system/internal/events"
	notificationprovider "github.com/Aditya7880900936/notification-system/internal/provider"
)

type SMSChannel struct {
	provider *notificationprovider.SMSProvider
}

func NewSMSChannel(provider *notificationprovider.SMSProvider) *SMSChannel {
	return &SMSChannel{
		provider: provider,
	}
}

func (s *SMSChannel) Send(
	ctx context.Context,
	event notificationevents.NotificationEvent,
) error {
	log.Printf(
		"[SMS] processing notification: id=%s recipient=%s template=%s",
		event.NotificationID,
		event.RecipientID,
		event.TemplateID,
	)

	return s.provider.Send(ctx, event)
}
