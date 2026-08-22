package notification

import (
	"context"
	"log"

	notificationevents "github.com/Aditya7880900936/notification-system/internal/events"
	notificationprovider "github.com/Aditya7880900936/notification-system/internal/provider"
)

type InAppChannel struct {
	provider *notificationprovider.InAppProvider
}

func NewInAppChannel(provider *notificationprovider.InAppProvider) *InAppChannel {
	return &InAppChannel{
		provider: provider,
	}
}

func (i *InAppChannel) Send(
	ctx context.Context,
	event notificationevents.NotificationEvent,
) error {
	log.Printf(
		"[IN_APP] processing notification: id=%s recipient=%s template=%s",
		event.NotificationID,
		event.RecipientID,
		event.TemplateID,
	)

	return i.provider.Send(ctx, event)
}
