package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/AJ-King-5153/dtqs/pkg/grpc/pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type APIGateway struct {
	client pb.TaskServiceClient
}

func NewAPIGateway(queueManagerAddr string) (*APIGateway, error) {
	conn, err := grpc.Dial(queueManagerAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, err
	}

	return &APIGateway{
		client: pb.NewTaskServiceClient(conn),
	}, nil
}

// POST /tasks - Submit a new task
func (ag *APIGateway) submitTask(c *gin.Context) {
	var req struct {
		TaskType   string            `json:"task_type" binding:"required"`
		Payload    map[string]string `json:"payload" binding:"required"`
		MaxRetries int32             `json:"max_retries"`
	}

	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	resp, err := ag.client.SubmitTask(ctx, &pb.SubmitTaskRequest{
		TaskType:   req.TaskType,
		Payload:    req.Payload,
		MaxRetries: req.MaxRetries,
	})

	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	c.JSON(http.StatusCreated, gin.H{
		"task_id":    resp.TaskId,
		"status":     resp.Status,
		"created_at": resp.CreatedAt.AsTime(),
	})
}

// GET /tasks/:id - Get task status
func (ag *APIGateway) getTask(c *gin.Context) {
	taskID := c.Param("id")

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	resp, err := ag.client.GetTaskStatus(ctx, &pb.GetTaskStatusRequest{
		TaskId: taskID,
	})

	if err != nil {
		c.JSON(http.StatusNotFound, gin.H{"error": "task not found"})
		return
	}

	c.JSON(http.StatusOK, gin.H{
		"task_id":      resp.TaskId,
		"status":       resp.Status,
		"task_type":    resp.TaskType,
		"payload":      resp.Payload,
		"retries":      resp.Retries,
		"created_at":   resp.CreatedAt.AsTime(),
		"updated_at":   resp.UpdatedAt.AsTime(),
		"error_log":    resp.ErrorLog,
		"result":       resp.Result,
	})
}

// GET /tasks - List tasks with filters
func (ag *APIGateway) listTasks(c *gin.Context) {
	status := c.Query("status")
	taskType := c.Query("task_type")
	limit := c.DefaultQuery("limit", "50")
	skip := c.DefaultQuery("skip", "0")

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var limitInt, skipInt int32
	if _, err := (&limitInt).UnmarshalText([]byte(limit)); err != nil {
		limitInt = 50
	}
	if _, err := (&skipInt).UnmarshalText([]byte(skip)); err != nil {
		skipInt = 0
	}

	resp, err := ag.client.ListTasks(ctx, &pb.ListTasksRequest{
		Status:   status,
		TaskType: taskType,
		Limit:    limitInt,
		Skip:     skipInt,
	})

	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	tasks := make([]gin.H, len(resp.Tasks))
	for i, task := range resp.Tasks {
		tasks[i] = gin.H{
			"task_id":    task.TaskId,
			"status":     task.Status,
			"task_type":  task.TaskType,
			"retries":    task.Retries,
			"created_at": task.CreatedAt.AsTime(),
			"updated_at": task.UpdatedAt.AsTime(),
		}
	}

	c.JSON(http.StatusOK, gin.H{
		"tasks": tasks,
		"total": resp.Total,
		"limit": limitInt,
		"skip":  skipInt,
	})
}

// POST /tasks/retry/:id - Retry a failed task
func (ag *APIGateway) retryTask(c *gin.Context) {
	taskID := c.Param("id")

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// First get the task
	task, err := ag.client.GetTaskStatus(ctx, &pb.GetTaskStatusRequest{
		TaskId: taskID,
	})

	if err != nil {
		c.JSON(http.StatusNotFound, gin.H{"error": "task not found"})
		return
	}

	if task.Status != "failed" && task.Status != "dead-letter" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "only failed or dead-letter tasks can be retried"})
		return
	}

	// Update status to queued
	resp, err := ag.client.UpdateTaskStatus(ctx, &pb.UpdateTaskStatusRequest{
		TaskId: taskID,
		Status: "queued",
	})

	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	c.JSON(http.StatusOK, gin.H{
		"success": resp.Success,
		"message": resp.Message,
	})
}

// Middleware for API key authentication
func authMiddleware(apiKey string) gin.HandlerFunc {
	return func(c *gin.Context) {
		if apiKey == "" {
			c.Next()
			return
		}

		key := c.GetHeader("X-API-Key")
		if key != apiKey {
			c.JSON(http.StatusUnauthorized, gin.H{"error": "invalid API key"})
			c.Abort()
			return
		}
		c.Next()
	}
}

func main() {
	queueManagerAddr := getEnv("QUEUE_MANAGER_ADDR", "localhost:50051")
	port := getEnv("PORT", "8080")
	apiKey := getEnv("API_KEY", "")

	ag, err := NewAPIGateway(queueManagerAddr)
	if err != nil {
		log.Fatalf("Failed to create API gateway: %v", err)
	}

	router := gin.Default()

	// Apply auth middleware if API key is set
	if apiKey != "" {
		router.Use(authMiddleware(apiKey))
	}

	// Health check
	router.GET("/health", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"status": "healthy"})
	})

	// Task routes
	router.POST("/tasks", ag.submitTask)
	router.GET("/tasks/:id", ag.getTask)
	router.GET("/tasks", ag.listTasks)
	router.POST("/tasks/retry/:id", ag.retryTask)

	log.Printf("API Gateway listening on port %s", port)
	if err := router.Run(":" + port); err != nil {
		log.Fatalf("Failed to start server: %v", err)
	}
}

func getEnv(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}