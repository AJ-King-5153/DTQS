package main

import (
	"context"
	"fmt"
	"log"
	"math"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/AJ-King-5153/dtqs/pkg/database"
	"github.com/AJ-King-5153/dtqs/pkg/grpc/pb"
	"github.com/AJ-King-5153/dtqs/pkg/models"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type QueueManager struct {
	pb.UnimplementedTaskServiceServer
	repo           *database.Repository
	retryPolicy    RetryPolicy
}

type RetryPolicy struct {
	MaxRetries        int
	BackoffMultiplier float64
	BaseDelay         time.Duration
}

func NewQueueManager(repo *database.Repository) *QueueManager {
	return &QueueManager{
		repo: repo,
		retryPolicy: RetryPolicy{
			MaxRetries:        3,
			BackoffMultiplier: 2.0,
			BaseDelay:         1 * time.Second,
		},
	}
}

func (qm *QueueManager) SubmitTask(ctx context.Context, req *pb.SubmitTaskRequest) (*pb.SubmitTaskResponse, error) {
	// Convert payload
	payload := make(map[string]interface{})
	for k, v := range req.Payload {
		payload[k] = v
	}

	task := &models.Task{
		TaskType:   req.TaskType,
		Payload:    payload,
		MaxRetries: int(req.MaxRetries),
	}

	if task.MaxRetries == 0 {
		task.MaxRetries = qm.retryPolicy.MaxRetries
	}

	if err := qm.repo.CreateTask(ctx, task); err != nil {
		return nil, fmt.Errorf("failed to create task: %w", err)
	}

	return &pb.SubmitTaskResponse{
		TaskId:    task.ID.Hex(),
		Status:    string(task.Status),
		CreatedAt: timestamppb.New(task.CreatedAt),
	}, nil
}

func (qm *QueueManager) GetTaskStatus(ctx context.Context, req *pb.GetTaskStatusRequest) (*pb.GetTaskStatusResponse, error) {
	task, err := qm.repo.GetTask(ctx, req.TaskId)
	if err != nil {
		return nil, err
	}

	payload := make(map[string]string)
	for k, v := range task.Payload {
		payload[k] = fmt.Sprintf("%v", v)
	}

	result := ""
	if task.Result != nil {
		result = fmt.Sprintf("%v", task.Result)
	}

	return &pb.GetTaskStatusResponse{
		TaskId:    task.ID.Hex(),
		Status:    string(task.Status),
		TaskType:  task.TaskType,
		Payload:   payload,
		Retries:   int32(task.Retries),
		CreatedAt: timestamppb.New(task.CreatedAt),
		UpdatedAt: timestamppb.New(task.UpdatedAt),
		ErrorLog:  task.ErrorLog,
		Result:    result,
	}, nil
}

func (qm *QueueManager) FetchNextTask(ctx context.Context, req *pb.FetchNextTaskRequest) (*pb.FetchNextTaskResponse, error) {
	task, err := qm.repo.FetchNextTask(ctx, req.TaskTypes)
	if err != nil {
		return nil, err
	}

	if task == nil {
		return &pb.FetchNextTaskResponse{HasTask: false}, nil
	}

	payload := make(map[string]string)
	for k, v := range task.Payload {
		payload[k] = fmt.Sprintf("%v", v)
	}

	return &pb.FetchNextTaskResponse{
		TaskId:   task.ID.Hex(),
		TaskType: task.TaskType,
		Payload:  payload,
		HasTask:  true,
	}, nil
}

func (qm *QueueManager) UpdateTaskStatus(ctx context.Context, req *pb.UpdateTaskStatusRequest) (*pb.UpdateTaskStatusResponse, error) {
	status := models.TaskStatus(req.Status)
	
	// Get current task to check retry logic
	task, err := qm.repo.GetTask(ctx, req.TaskId)
	if err != nil {
		return &pb.UpdateTaskStatusResponse{
			Success: false,
			Message: fmt.Sprintf("failed to get task: %v", err),
		}, nil
	}

	// Handle failure with retry logic
	if status == models.StatusFailed {
		if task.Retries < task.MaxRetries {
			// Schedule retry with exponential backoff
			delay := qm.calculateBackoff(task.Retries)
			log.Printf("Task %s failed, retrying in %v (attempt %d/%d)", 
				req.TaskId, delay, task.Retries+1, task.MaxRetries)
			
			// Wait for backoff period
			time.Sleep(delay)
			
			if err := qm.repo.IncrementRetry(ctx, req.TaskId); err != nil {
				return &pb.UpdateTaskStatusResponse{
					Success: false,
					Message: fmt.Sprintf("failed to increment retry: %v", err),
				}, nil
			}
			
			return &pb.UpdateTaskStatusResponse{
				Success: true,
				Message: fmt.Sprintf("task queued for retry %d/%d", task.Retries+1, task.MaxRetries),
			}, nil
		} else {
			// Move to dead letter queue
			log.Printf("Task %s exhausted retries, moving to dead letter queue", req.TaskId)
			if err := qm.repo.MoveToDeadLetter(ctx, task, req.ErrorMessage); err != nil {
				return &pb.UpdateTaskStatusResponse{
					Success: false,
					Message: fmt.Sprintf("failed to move to dead letter: %v", err),
				}, nil
			}
			return &pb.UpdateTaskStatusResponse{
				Success: true,
				Message: "task moved to dead letter queue",
			}, nil
		}
	}

	// Update task status normally
	if err := qm.repo.UpdateTaskStatus(ctx, req.TaskId, status, req.ErrorMessage, req.Result, req.WorkerId); err != nil {
		return &pb.UpdateTaskStatusResponse{
			Success: false,
			Message: fmt.Sprintf("failed to update: %v", err),
		}, nil
	}

	return &pb.UpdateTaskStatusResponse{
		Success: true,
		Message: "task updated successfully",
	}, nil
}

func (qm *QueueManager) ListTasks(ctx context.Context, req *pb.ListTasksRequest) (*pb.ListTasksResponse, error) {
	filter := models.TaskFilter{
		Limit: int(req.Limit),
		Skip:  int(req.Skip),
	}

	if req.Status != "" {
		status := models.TaskStatus(req.Status)
		filter.Status = &status
	}

	if req.TaskType != "" {
		filter.TaskType = &req.TaskType
	}

	if filter.Limit == 0 {
		filter.Limit = 50
	}

	tasks, total, err := qm.repo.ListTasks(ctx, filter)
	if err != nil {
		return nil, err
	}

	pbTasks := make([]*pb.GetTaskStatusResponse, len(tasks))
	for i, task := range tasks {
		payload := make(map[string]string)
		for k, v := range task.Payload {
			payload[k] = fmt.Sprintf("%v", v)
		}

		result := ""
		if task.Result != nil {
			result = fmt.Sprintf("%v", task.Result)
		}

		pbTasks[i] = &pb.GetTaskStatusResponse{
			TaskId:    task.ID.Hex(),
			Status:    string(task.Status),
			TaskType:  task.TaskType,
			Payload:   payload,
			Retries:   int32(task.Retries),
			CreatedAt: timestamppb.New(task.CreatedAt),
			UpdatedAt: timestamppb.New(task.UpdatedAt),
			ErrorLog:  task.ErrorLog,
			Result:    result,
		}
	}

	return &pb.ListTasksResponse{
		Tasks: pbTasks,
		Total: int32(total),
	}, nil
}

func (qm *QueueManager) calculateBackoff(retries int) time.Duration {
	backoff := float64(qm.retryPolicy.BaseDelay) * math.Pow(qm.retryPolicy.BackoffMultiplier, float64(retries))
	return time.Duration(backoff)
}

func main() {
	// Configuration from environment
	mongoURI := getEnv("MONGO_URI", "mongodb://localhost:27017")
	dbName := getEnv("MONGO_DB", "dtqs")
	grpcPort := getEnv("GRPC_PORT", "50051")

	// Initialize repository
	repo, err := database.NewRepository(mongoURI, dbName)
	if err != nil {
		log.Fatalf("Failed to initialize repository: %v", err)
	}
	defer repo.Close(context.Background())

	// Create queue manager
	qm := NewQueueManager(repo)

	// Start gRPC server
	lis, err := net.Listen("tcp", fmt.Sprintf(":%s", grpcPort))
	if err != nil {
		log.Fatalf("Failed to listen: %v", err)
	}

	grpcServer := grpc.NewServer()
	pb.RegisterTaskServiceServer(grpcServer, qm)

	// Graceful shutdown
	go func() {
		log.Printf("Queue Manager gRPC server listening on port %s", grpcPort)
		if err := grpcServer.Serve(lis); err != nil {
			log.Fatalf("Failed to serve: %v", err)
		}
	}()

	// Wait for interrupt signal
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, os.Interrupt, syscall.SIGTERM)
	<-sigChan

	log.Println("Shutting down gracefully...")
	grpcServer.GracefulStop()
}

func getEnv(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}