package events

type NotificationEvent struct {
	NotificationID string            `json:"notification_id"`
	RecipientID    string            `json:"recipient_id"`
	TemplateID     string            `json:"template_id"`
	Variables      map[string]string `json:"variables"`
	Channels       []int32           `json:"channels"`
	Priority       int32             `json:"priority"`
	ScheduledAt    string            `json:"scheduled_at"`
}
