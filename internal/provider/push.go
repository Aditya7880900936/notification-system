package provider

import (
	"context"
	"errors"
	"log"
	"os"

	notificationevents "github.com/Aditya7880900936/notification-system/internal/events"
)

type PushProvider struct {
	Fail bool
}

func NewMockPushProvider() *PushProvider {
	return &PushProvider{
		Fail: os.Getenv("MOCK_PUSH_FAIL") == "true",
	}
}

func (p *PushProvider) Send(
	ctx context.Context,
	event notificationevents.NotificationEvent,
) error {
	if p.Fail {
		log.Printf(
			"[MOCK PUSH] failed: notification=%s",
			event.NotificationID,
		)
		return errors.New("mock push provider failure")
	}

	log.Printf(
		"[MOCK PUSH] sent: notification=%s recipient=%s template=%s",
		event.NotificationID,
		event.RecipientID,
		event.TemplateID,
	)

	return nil
}
