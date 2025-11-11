package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/AJ-King-5153/dtqs/pkg/grpc/pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type Worker struct {
	id             string
	client         pb.TaskServiceClient
	taskHandlers   map[string]TaskHandler
	pollInterval   time.Duration
	maxConcurrent  int
	semaphore      chan struct{}
}

type TaskHandler func(ctx context.Context, payload map[string]string) (interface{}, error)

func NewWorker(queueManagerAddr string, maxConcurrent int) (*Worker, error) {
	conn, err := grpc.Dial(queueManagerAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, err
	}

	workerID := uuid.New().String()

	return &Worker{
		id:            workerID,
		client:        pb.NewTaskServiceClient(conn),
		taskHandlers:  make(map[string]TaskHandler),
		pollInterval:  1 * time.Second,
		maxConcurrent: maxConcurrent,
		semaphore:     make(chan struct{}, maxConcurrent),
	}, nil
}

func (w *Worker) RegisterHandler(taskType string, handler TaskHandler) {
	w.taskHandlers[taskType] = handler
}

func (w *Worker) Start(ctx context.Context) {
	log.Printf("Worker %s started with max concurrency: %d", w.id, w.maxConcurrent)

	ticker := time.NewTicker(w.pollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			log.Printf("Worker %s shutting down", w.id)
			return
		case <-ticker.C:
			w.fetchAndProcess(ctx)
		}
	}
}

func (w *Worker) fetchAndProcess(ctx context.Context) {
	// Get supported task types
	taskTypes := make([]string, 0, len(w.taskHandlers))
	for taskType := range w.taskHandlers {
		taskTypes = append(taskTypes, taskType)
	}

	// Acquire semaphore slot
	select {
	case w.semaphore <- struct{}{}:
		defer func() { <-w.semaphore }()
	default:
		// All worker slots are busy
		return
	}

	// Fetch next task
	fetchCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	resp, err := w.client.FetchNextTask(fetchCtx, &pb.FetchNextTaskRequest{
		WorkerId:  w.id,
		TaskTypes: taskTypes,
	})

	if err != nil {
		log.Printf("Worker %s: error fetching task: %v", w.id, err)
		return
	}

	if !resp.HasTask {
		return
	}

	// Process task in goroutine
	go w.processTask(ctx, resp)
}

func (w *Worker) processTask(ctx context.Context, task *pb.FetchNextTaskResponse) {
	log.Printf("Worker %s: processing task %s (type: %s)", w.id, task.TaskId, task.TaskType)

	handler, exists := w.taskHandlers[task.TaskType]
	if !exists {
		w.updateTaskStatus(ctx, task.TaskId, "failed", fmt.Sprintf("no handler for task type: %s", task.TaskType), "")
		return
	}

	// Execute task with timeout
	taskCtx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()

	result, err := handler(taskCtx, task.Payload)
	
	if err != nil {
		log.Printf("Worker %s: task %s failed: %v", w.id, task.TaskId, err)
		w.updateTaskStatus(ctx, task.TaskId, "failed", err.Error(), "")
		return
	}

	log.Printf("Worker %s: task %s completed successfully", w.id, task.TaskId)
	resultStr := fmt.Sprintf("%v", result)
	w.updateTaskStatus(ctx, task.TaskId, "completed", "", resultStr)
}

func (w *Worker) updateTaskStatus(ctx context.Context, taskID, status, errorMsg, result string) {
	updateCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	resp, err := w.client.UpdateTaskStatus(updateCtx, &pb.UpdateTaskStatusRequest{
		TaskId:       taskID,
		Status:       status,
		ErrorMessage: errorMsg,
		Result:       result,
		WorkerId:     w.id,
	})

	if err != nil {
		log.Printf("Worker %s: failed to update task status: %v", w.id, err)
		return
	}

	if !resp.Success {
		log.Printf("Worker %s: task update failed: %s", w.id, resp.Message)
	}
}

// Example task handlers
func emailTaskHandler(ctx context.Context, payload map[string]string) (interface{}, error) {
	log.Printf("Sending email to: %s", payload["recipient"])
	
	// Simulate email sending
	time.Sleep(2 * time.Second)
	
	return map[string]string{
		"status": "sent",
		"recipient": payload["recipient"],
	}, nil
}

func dataProcessingHandler(ctx context.Context, payload map[string]string) (interface{}, error) {
	log.Printf("Processing data: %s", payload["data"])
	
	// Simulate data processing
	time.Sleep(3 * time.Second)
	
	return map[string]interface{}{
		"processed": true,
		"records": 1000,
	}, nil
}

func reportGenerationHandler(ctx context.Context, payload map[string]string) (interface{}, error) {
	log.Printf("Generating report: %s", payload["report_type"])
	
	// Simulate report generation
	time.Sleep(5 * time.Second)
	
	return map[string]string{
		"report_url": fmt.Sprintf("https://reports.example.com/%s", payload["report_type"]),
		"generated_at": time.Now().Format(time.RFC3339),
	}, nil
}

func main() {
	queueManagerAddr := getEnv("QUEUE_MANAGER_ADDR", "localhost:50051")
	maxConcurrent := 10 // Number of concurrent tasks this worker can handle

	worker, err := NewWorker(queueManagerAddr, maxConcurrent)
	if err != nil {
		log.Fatalf("Failed to create worker: %v", err)
	}

	// Register task handlers
	worker.RegisterHandler("email", emailTaskHandler)
	worker.RegisterHandler("data_processing", dataProcessingHandler)
	worker.RegisterHandler("report_generation", reportGenerationHandler)

	// Start worker with graceful shutdown
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go worker.Start(ctx)

	// Wait for interrupt signal
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, os.Interrupt, syscall.SIGTERM)
	<-sigChan

	log.Println("Shutting down worker gracefully...")
	cancel()
	
	// Give running tasks time to complete
	time.Sleep(5 * time.Second)
}

func getEnv(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}