package models

import (
	"time"

	"go.mongodb.org/mongo-driver/bson/primitive"
)

// TaskStatus represents the current state of a task
type TaskStatus string

const (
	StatusQueued     TaskStatus = "queued"
	StatusRunning    TaskStatus = "running"
	StatusCompleted  TaskStatus = "completed"
	StatusFailed     TaskStatus = "failed"
	StatusRetried    TaskStatus = "retried"
	StatusDeadLetter TaskStatus = "dead-letter"
)

// Task represents a job in the queue system
type Task struct {
	ID          primitive.ObjectID `bson:"_id,omitempty" json:"id"`
	Status      TaskStatus         `bson:"status" json:"status"`
	Payload     map[string]interface{} `bson:"payload" json:"payload"`
	TaskType    string             `bson:"task_type" json:"task_type"`
	Retries     int                `bson:"retries" json:"retries"`
	MaxRetries  int                `bson:"max_retries" json:"max_retries"`
	CreatedAt   time.Time          `bson:"created_at" json:"created_at"`
	UpdatedAt   time.Time          `bson:"updated_at" json:"updated_at"`
	StartedAt   *time.Time         `bson:"started_at,omitempty" json:"started_at,omitempty"`
	CompletedAt *time.Time         `bson:"completed_at,omitempty" json:"completed_at,omitempty"`
	ErrorLog    []string           `bson:"error_log,omitempty" json:"error_log,omitempty"`
	Result      interface{}        `bson:"result,omitempty" json:"result,omitempty"`
	WorkerID    string             `bson:"worker_id,omitempty" json:"worker_id,omitempty"`
}

// DeadTask represents a permanently failed task
type DeadTask struct {
	ID           primitive.ObjectID `bson:"_id,omitempty" json:"id"`
	OriginalID   primitive.ObjectID `bson:"original_id" json:"original_id"`
	Payload      map[string]interface{} `bson:"payload" json:"payload"`
	TaskType     string             `bson:"task_type" json:"task_type"`
	ErrorMessage string             `bson:"error_message" json:"error_message"`
	RetryCount   int                `bson:"retry_count" json:"retry_count"`
	Timestamp    time.Time          `bson:"timestamp" json:"timestamp"`
	LastError    string             `bson:"last_error" json:"last_error"`
}

// TaskFilter represents query parameters for listing tasks
type TaskFilter struct {
	Status    *TaskStatus
	TaskType  *string
	FromDate  *time.Time
	ToDate    *time.Time
	Limit     int
	Skip      int
}