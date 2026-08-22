package provider

import (
	"context"
	"errors"
	"log"
	"os"

	notificationevents "github.com/Aditya7880900936/notification-system/internal/events"
)

type InAppProvider struct {
	Fail bool
}

func NewMockInAppProvider() *InAppProvider {
	return &InAppProvider{
		Fail: os.Getenv("MOCK_INAPP_FAIL") == "true",
	}
}

func (p *InAppProvider) Send(
	ctx context.Context,
	event notificationevents.NotificationEvent,
) error {
	if p.Fail {
		log.Printf(
			"[MOCK IN_APP] failed: notification=%s",
			event.NotificationID,
		)
		return errors.New("mock in-app provider failure")
	}

	log.Printf(
		"[MOCK IN_APP] sent: notification=%s recipient=%s template=%s",
		event.NotificationID,
		event.RecipientID,
		event.TemplateID,
	)

	return nil
}
