package main

import (
	"context"
	"log"
	"net"
	
    "google.golang.org/grpc/reflection"
	notificationv1 "github.com/Aditya7880900936/notification-system/gen/notification/v1"
	"google.golang.org/grpc"
)

type notificationServer struct {
	notificationv1.UnimplementedNotificationServiceServer
}

func (s *notificationServer) CreateNotification(
	ctx context.Context,
	req *notificationv1.CreateNotificationRequest,
) (*notificationv1.CreateNotificationResponse, error) {

	log.Printf("CreateNotification: recipient=%s template=%s",
		req.GetRecipientId(),
		req.GetTemplateId(),
	)

	return &notificationv1.CreateNotificationResponse{
		NotificationId: "test-notification-id",
		Status:         notificationv1.NotificationStatus_PENDING,
	}, nil
}

func main() {
	listener, err := net.Listen("tcp", ":50051")
	if err != nil {
		log.Fatal(err)
	}

	server := grpc.NewServer()

	notificationv1.RegisterNotificationServiceServer(
		server,
		&notificationServer{},
	)

	reflection.Register(server)

	log.Println("Notification gRPC server running on :50051")

	if err := server.Serve(listener); err != nil {
		log.Fatal(err)
	}
}