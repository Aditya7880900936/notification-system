package notification

import (
	"context"
	"log"

	notificationevents "github.com/Aditya7880900936/notification-system/internal/events"
	notificationprovider "github.com/Aditya7880900936/notification-system/internal/provider"
)

type PushChannel struct {
	provider *notificationprovider.PushProvider
}

func NewPushChannel(provider *notificationprovider.PushProvider) *PushChannel {
	return &PushChannel{
		provider: provider,
	}
}

func (p *PushChannel) Send(
	ctx context.Context,
	event notificationevents.NotificationEvent,
) error {
	log.Printf(
		"[PUSH] processing notification: id=%s recipient=%s template=%s",
		event.NotificationID,
		event.RecipientID,
		event.TemplateID,
	)

	return p.provider.Send(ctx, event)
}
