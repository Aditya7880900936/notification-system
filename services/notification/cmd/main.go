package main

import (
	"context"
	"log"
	"net"
	"os"

	notificationv1 "github.com/Aditya7880900936/notification-system/gen/notification/v1"
	notificationdb "github.com/Aditya7880900936/notification-system/internal/db"
	notificationevents "github.com/Aditya7880900936/notification-system/internal/events"
	notificationkafka "github.com/Aditya7880900936/notification-system/internal/kafka"
	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"
)

type notificationServer struct {
	notificationv1.UnimplementedNotificationServiceServer
	producer *notificationkafka.Producer
	repo     *notificationdb.NotificationRepository
}

func channelValues(channels []notificationv1.Channel) []int32 {
	values := make([]int32, len(channels))

	for i, channel := range channels {
		values[i] = int32(channel)
	}

	return values
}

func (s *notificationServer) CreateNotification(
	ctx context.Context,
	req *notificationv1.CreateNotificationRequest,
) (*notificationv1.CreateNotificationResponse, error) {

	log.Printf(
		"CreateNotification: recipient=%s template=%s",
		req.GetRecipientId(),
		req.GetTemplateId(),
	)

	notificationID := uuid.New().String()

	event := notificationevents.NotificationEvent{
		NotificationID: notificationID,
		RecipientID:    req.GetRecipientId(),
		TemplateID:     req.GetTemplateId(),
		Variables:      req.GetVariables(),
		Channels:       channelValues(req.GetChannels()),
		Priority:       int32(req.GetPriority()),
		ScheduledAt:    req.GetScheduledAt(),
	}

	// Persist notification first.
	if err := s.repo.Create(
		ctx,
		event,
		int32(notificationv1.NotificationStatus_PENDING),
	); err != nil {
		log.Printf("failed to create notification in database: %v", err)
		return nil, err
	}

	log.Printf(
		"notification persisted: %s",
		notificationID,
	)

	// Publish notification event to Kafka.
	if err := s.producer.Publish(ctx, notificationID, event); err != nil {
		log.Printf("failed to publish notification event: %v", err)

		errorMessage := err.Error()

		_ = s.repo.UpdateStatus(
			ctx,
			notificationID,
			int32(notificationv1.NotificationStatus_FAILED),
			&errorMessage,
		)

		return nil, err
	}

	log.Printf(
		"notification event published: %s",
		notificationID,
	)

	return &notificationv1.CreateNotificationResponse{
		NotificationId: notificationID,
		Status:         notificationv1.NotificationStatus_PENDING,
	}, nil
}

func main() {
	ctx := context.Background()

	databaseURL := os.Getenv("DATABASE_URL")
	if databaseURL == "" {
		databaseURL = "postgres://notification:notification@localhost:5432/notifications"
	}

	database, err := notificationdb.NewPostgres(ctx, databaseURL)
	if err != nil {
		log.Fatalf("failed to connect to postgres: %v", err)
	}
	defer database.Close()

	repo := notificationdb.NewNotificationRepository(database)

	listener, err := net.Listen("tcp", ":50051")
	if err != nil {
		log.Fatal(err)
	}

	producer := notificationkafka.NewProducer(
		"localhost:9092",
		"notifications",
	)
	defer producer.Close()

	server := grpc.NewServer()

	notificationv1.RegisterNotificationServiceServer(
		server,
		&notificationServer{
			producer: producer,
			repo:     repo,
		},
	)

	reflection.Register(server)

	log.Println("Notification gRPC server running on :50051")

	if err := server.Serve(listener); err != nil {
		log.Fatal(err)
	}
}
