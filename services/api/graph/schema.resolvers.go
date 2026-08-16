package graph

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	notificationv1 "github.com/Aditya7880900936/notification-system/gen/notification/v1"
	notificationevents "github.com/Aditya7880900936/notification-system/internal/events"
	"github.com/Aditya7880900936/notification-system/services/api/graph/model"
	"github.com/google/uuid"
)

// CreateNotification is the resolver for the createNotification field.
func (r *mutationResolver) CreateNotification(
	ctx context.Context,
	input model.NotificationInput,
) (*model.Notification, error) {
	if r.DB == nil {
		return nil, fmt.Errorf("notification repository is not configured")
	}

	if r.Producer == nil {
		return nil, fmt.Errorf("kafka producer is not configured")
	}

	// Convert GraphQL variables JSON string into a map.
	var variables map[string]string

	if input.Variables != nil && *input.Variables != "" {
		if err := json.Unmarshal([]byte(*input.Variables), &variables); err != nil {
			return nil, fmt.Errorf("invalid variables JSON: %w", err)
		}
	}

	event := notificationevents.NotificationEvent{
		NotificationID: newNotificationID(),
		RecipientID:    input.RecipientID,
		TemplateID:     input.TemplateID,
		Variables:      variables,
		Channels:       channelsToInt32(input.Channels),
		Priority:       priorityToInt32(input.Priority),
	}

	if input.ScheduledAt != nil {
		event.ScheduledAt = *input.ScheduledAt
	}

	// Save notification as PENDING first.
	if err := r.DB.Create(
		ctx,
		event,
		int32(notificationv1.NotificationStatus_PENDING),
	); err != nil {
		return nil, err
	}

	// Publish event to Kafka.
	if err := r.Producer.Publish(
		ctx,
		event.NotificationID,
		event,
	); err != nil {
		errorMessage := err.Error()

		_ = r.DB.UpdateStatus(
			ctx,
			event.NotificationID,
			int32(notificationv1.NotificationStatus_FAILED),
			&errorMessage,
		)

		return nil, fmt.Errorf("publish notification event: %w", err)
	}

	return &model.Notification{
		ID:          event.NotificationID,
		RecipientID: event.RecipientID,
		TemplateID:  event.TemplateID,
		Status:      model.NotificationStatusPending,
		Channels:    input.Channels,
		Priority:    input.Priority,
		ScheduledAt: input.ScheduledAt,
	}, nil
}

// Notification is the resolver for the notification field.
func (r *queryResolver) Notification(
	ctx context.Context,
	id string,
) (*model.Notification, error) {
	notification, err := r.DB.Get(ctx, id)
	if err != nil {
		return nil, err
	}

	return &model.Notification{
		ID:          notification.ID,
		RecipientID: notification.RecipientID,
		TemplateID:  notification.TemplateID,
		Status:      notificationStatusToModel(notification.Status),
		Channels:    channelsToModel(notification.Channels),
		Priority:    priorityToModel(notification.Priority),
		ScheduledAt: scheduledAtToString(notification.ScheduledAt),
	}, nil
}

func notificationStatusToModel(status int32) model.NotificationStatus {
	switch status {
	case 1:
		return model.NotificationStatusPending
	case 2:
		return model.NotificationStatusScheduled
	case 3:
		return model.NotificationStatusProcessing
	case 4:
		return model.NotificationStatusSent
	case 5:
		return model.NotificationStatusDelivered
	case 6:
		return model.NotificationStatusFailed
	case 7:
		return model.NotificationStatusCancelled
	default:
		return model.NotificationStatusPending
	}
}

func priorityToModel(priority int32) model.Priority {
	switch priority {
	case 1:
		return model.PriorityLow
	case 2:
		return model.PriorityNormal
	case 3:
		return model.PriorityHigh
	case 4:
		return model.PriorityCritical
	default:
		return model.PriorityNormal
	}
}

func channelToModel(channel int32) model.Channel {
	switch channel {
	case 1:
		return model.ChannelEmail
	case 2:
		return model.ChannelSms
	case 3:
		return model.ChannelPush
	case 4:
		return model.ChannelInApp
	default:
		return model.ChannelEmail
	}
}

func channelsToModel(channels []int32) []model.Channel {
	result := make([]model.Channel, len(channels))

	for i, channel := range channels {
		result[i] = channelToModel(channel)
	}

	return result
}

func channelsToInt32(channels []model.Channel) []int32 {
	result := make([]int32, len(channels))

	for i, channel := range channels {
		switch channel {
		case model.ChannelEmail:
			result[i] = 1
		case model.ChannelSms:
			result[i] = 2
		case model.ChannelPush:
			result[i] = 3
		case model.ChannelInApp:
			result[i] = 4
		default:
			result[i] = 0
		}
	}

	return result
}

func priorityToInt32(priority model.Priority) int32 {
	switch priority {
	case model.PriorityLow:
		return 1
	case model.PriorityNormal:
		return 2
	case model.PriorityHigh:
		return 3
	case model.PriorityCritical:
		return 4
	default:
		return 0
	}
}

func scheduledAtToString(value *time.Time) *string {
	if value == nil || value.IsZero() {
		return nil
	}

	result := value.Format(time.RFC3339)
	return &result
}

func newNotificationID() string {
	return uuid.New().String()
}

// Mutation returns MutationResolver implementation.
func (r *Resolver) Mutation() MutationResolver {
	return &mutationResolver{r}
}

// Query returns QueryResolver implementation.
func (r *Resolver) Query() QueryResolver {
	return &queryResolver{r}
}

type (
	mutationResolver struct{ *Resolver }
	queryResolver    struct{ *Resolver }
)
