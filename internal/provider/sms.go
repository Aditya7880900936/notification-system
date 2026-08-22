package provider

import (
	"context"
	"errors"
	"log"
	"os"

	notificationevents "github.com/Aditya7880900936/notification-system/internal/events"
)

type SMSProvider struct {
	Fail bool
}

func NewMockSMSProvider() *SMSProvider {
	return &SMSProvider{
		Fail: os.Getenv("MOCK_SMS_FAIL") == "true",
	}
}

func (p *SMSProvider) Send(
	ctx context.Context,
	event notificationevents.NotificationEvent,
) error {
	if p.Fail {
		log.Printf(
			"[MOCK SMS] failed: notification=%s",
			event.NotificationID,
		)
		return errors.New("mock sms provider failure")
	}

	log.Printf(
		"[MOCK SMS] sent: notification=%s recipient=%s template=%s",
		event.NotificationID,
		event.RecipientID,
		event.TemplateID,
	)

	return nil
}
