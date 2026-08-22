package notification

import (
	"context"
	"fmt"
	"log"

	notificationv1 "github.com/Aditya7880900936/notification-system/gen/notification/v1"
	notificationevents "github.com/Aditya7880900936/notification-system/internal/events"
	notificationprovider "github.com/Aditya7880900936/notification-system/internal/provider"
)

type Dispatcher struct {
	channels map[notificationv1.Channel]Channel
}

func NewDispatcher() *Dispatcher {
	emailProvider := notificationprovider.NewMockEmailProvider()
	smsProvider := notificationprovider.NewMockSMSProvider()
	pushProvider := notificationprovider.NewMockPushProvider()
	inAppProvider := notificationprovider.NewMockInAppProvider()

	return &Dispatcher{
		channels: map[notificationv1.Channel]Channel{
			notificationv1.Channel_EMAIL:  NewEmailChannel(emailProvider),
			notificationv1.Channel_SMS:    NewSMSChannel(smsProvider),
			notificationv1.Channel_PUSH:   NewPushChannel(pushProvider),
			notificationv1.Channel_IN_APP: NewInAppChannel(inAppProvider),
		},
	}
}

func (d *Dispatcher) Dispatch(
	ctx context.Context,
	event notificationevents.NotificationEvent,
) error {
	for _, channel := range event.Channels {
		handler, ok := d.channels[notificationv1.Channel(channel)]
		if !ok {
			return fmt.Errorf("unsupported notification channel: %d", channel)
		}

		log.Printf(
			"dispatching notification=%s channel=%d",
			event.NotificationID,
			channel,
		)

		if err := handler.Send(ctx, event); err != nil {
			return fmt.Errorf("channel %d: %w", channel, err)
		}
	}

	return nil
}
