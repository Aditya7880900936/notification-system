package provider

import (
	"context"
	"errors"
	"log"
	"os"

	notificationevents "github.com/Aditya7880900936/notification-system/internal/events"
)

type MockEmailProvider struct {
	Fail bool
}

func NewMockEmailProvider() *MockEmailProvider {
	return &MockEmailProvider{
		Fail: os.Getenv("MOCK_EMAIL_FAIL") == "true",
	}
}

func (p *MockEmailProvider) Send(
	ctx context.Context,
	event notificationevents.NotificationEvent,
) error {
	if p.Fail {
		log.Printf(
			"[MOCK EMAIL] failed: notification=%s",
			event.NotificationID,
		)
		return errors.New("mock email provider failure")
	}

	log.Printf(
		"[MOCK EMAIL] sent: notification=%s recipient=%s template=%s",
		event.NotificationID,
		event.RecipientID,
		event.TemplateID,
	)

	return nil
}
