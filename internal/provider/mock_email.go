package provider

import (
	"context"
	"log"

	notificationevents "github.com/Aditya7880900936/notification-system/internal/events"
)

type MockEmailProvider struct{}

func NewMockEmailProvider() *MockEmailProvider {
	return &MockEmailProvider{}
}

func (p *MockEmailProvider) Send(
	ctx context.Context,
	event notificationevents.NotificationEvent,
) error {
	log.Printf(
		"[MOCK EMAIL] sent: notification=%s recipient=%s template=%s",
		event.NotificationID,
		event.RecipientID,
		event.TemplateID,
	)

	return nil
}
