package database

import (
	"context"
	"fmt"
	"time"

	"github.com/AJ-King-5153/dtqs/pkg/models"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

type Repository struct {
	client     *mongo.Client
	db         *mongo.Database
	tasks      *mongo.Collection
	deadTasks  *mongo.Collection
}

func NewRepository(uri, dbName string) (*Repository, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	client, err := mongo.Connect(ctx, options.Client().ApplyURI(uri))
	if err != nil {
		return nil, fmt.Errorf("failed to connect to MongoDB: %w", err)
	}

	if err := client.Ping(ctx, nil); err != nil {
		return nil, fmt.Errorf("failed to ping MongoDB: %w", err)
	}

	db := client.Database(dbName)
	repo := &Repository{
		client:    client,
		db:        db,
		tasks:     db.Collection("tasks"),
		deadTasks: db.Collection("dead_tasks"),
	}

	if err := repo.createIndexes(ctx); err != nil {
		return nil, err
	}

	return repo, nil
}

func (r *Repository) createIndexes(ctx context.Context) error {
	// Index on status for faster queries
	_, err := r.tasks.Indexes().CreateOne(ctx, mongo.IndexModel{
		Keys: bson.D{{Key: "status", Value: 1}},
	})
	if err != nil {
		return fmt.Errorf("failed to create status index: %w", err)
	}

	// Compound index for status and created_at
	_, err = r.tasks.Indexes().CreateOne(ctx, mongo.IndexModel{
		Keys: bson.D{
			{Key: "status", Value: 1},
			{Key: "created_at", Value: 1},
		},
	})
	if err != nil {
		return fmt.Errorf("failed to create compound index: %w", err)
	}

	return nil
}

func (r *Repository) CreateTask(ctx context.Context, task *models.Task) error {
	task.ID = primitive.NewObjectID()
	task.Status = models.StatusQueued
	task.CreatedAt = time.Now()
	task.UpdatedAt = time.Now()
	task.Retries = 0

	if task.MaxRetries == 0 {
		task.MaxRetries = 3
	}

	_, err := r.tasks.InsertOne(ctx, task)
	return err
}

func (r *Repository) GetTask(ctx context.Context, id string) (*models.Task, error) {
	objID, err := primitive.ObjectIDFromHex(id)
	if err != nil {
		return nil, fmt.Errorf("invalid task ID: %w", err)
	}

	var task models.Task
	err = r.tasks.FindOne(ctx, bson.M{"_id": objID}).Decode(&task)
	if err == mongo.ErrNoDocuments {
		return nil, fmt.Errorf("task not found")
	}
	return &task, err
}

func (r *Repository) FetchNextTask(ctx context.Context, taskTypes []string) (*models.Task, error) {
	filter := bson.M{"status": models.StatusQueued}
	if len(taskTypes) > 0 {
		filter["task_type"] = bson.M{"$in": taskTypes}
	}

	update := bson.M{
		"$set": bson.M{
			"status":     models.StatusRunning,
			"updated_at": time.Now(),
			"started_at": time.Now(),
		},
	}

	opts := options.FindOneAndUpdate().
		SetSort(bson.D{{Key: "created_at", Value: 1}}).
		SetReturnDocument(options.After)

	var task models.Task
	err := r.tasks.FindOneAndUpdate(ctx, filter, update, opts).Decode(&task)
	if err == mongo.ErrNoDocuments {
		return nil, nil // No tasks available
	}
	return &task, err
}

func (r *Repository) UpdateTaskStatus(ctx context.Context, id string, status models.TaskStatus, errorMsg string, result interface{}, workerID string) error {
	objID, err := primitive.ObjectIDFromHex(id)
	if err != nil {
		return fmt.Errorf("invalid task ID: %w", err)
	}

	update := bson.M{
		"$set": bson.M{
			"status":     status,
			"updated_at": time.Now(),
			"worker_id":  workerID,
		},
	}

	if errorMsg != "" {
		update["$push"] = bson.M{"error_log": errorMsg}
	}

	if result != nil {
		update["$set"].(bson.M)["result"] = result
	}

	if status == models.StatusCompleted {
		update["$set"].(bson.M)["completed_at"] = time.Now()
	}

	_, err = r.tasks.UpdateOne(ctx, bson.M{"_id": objID}, update)
	return err
}

func (r *Repository) IncrementRetry(ctx context.Context, id string) error {
	objID, err := primitive.ObjectIDFromHex(id)
	if err != nil {
		return fmt.Errorf("invalid task ID: %w", err)
	}

	update := bson.M{
		"$inc": bson.M{"retries": 1},
		"$set": bson.M{
			"status":     models.StatusQueued,
			"updated_at": time.Now(),
		},
	}

	_, err = r.tasks.UpdateOne(ctx, bson.M{"_id": objID}, update)
	return err
}

func (r *Repository) MoveToDeadLetter(ctx context.Context, task *models.Task, lastError string) error {
	deadTask := &models.DeadTask{
		ID:           primitive.NewObjectID(),
		OriginalID:   task.ID,
		Payload:      task.Payload,
		TaskType:     task.TaskType,
		RetryCount:   task.Retries,
		Timestamp:    time.Now(),
		LastError:    lastError,
	}

	if len(task.ErrorLog) > 0 {
		deadTask.ErrorMessage = task.ErrorLog[len(task.ErrorLog)-1]
	}

	_, err := r.deadTasks.InsertOne(ctx, deadTask)
	if err != nil {
		return err
	}

	// Update original task status
	objID := task.ID
	update := bson.M{
		"$set": bson.M{
			"status":     models.StatusDeadLetter,
			"updated_at": time.Now(),
		},
	}
	_, err = r.tasks.UpdateOne(ctx, bson.M{"_id": objID}, update)
	return err
}

func (r *Repository) ListTasks(ctx context.Context, filter models.TaskFilter) ([]*models.Task, int64, error) {
	query := bson.M{}

	if filter.Status != nil {
		query["status"] = *filter.Status
	}
	if filter.TaskType != nil {
		query["task_type"] = *filter.TaskType
	}
	if filter.FromDate != nil {
		query["created_at"] = bson.M{"$gte": *filter.FromDate}
	}
	if filter.ToDate != nil {
		if _, exists := query["created_at"]; exists {
			query["created_at"].(bson.M)["$lte"] = *filter.ToDate
		} else {
			query["created_at"] = bson.M{"$lte": *filter.ToDate}
		}
	}

	opts := options.Find().
		SetSort(bson.D{{Key: "created_at", Value: -1}}).
		SetLimit(int64(filter.Limit)).
		SetSkip(int64(filter.Skip))

	cursor, err := r.tasks.Find(ctx, query, opts)
	if err != nil {
		return nil, 0, err
	}
	defer cursor.Close(ctx)

	var tasks []*models.Task
	if err := cursor.All(ctx, &tasks); err != nil {
		return nil, 0, err
	}

	total, err := r.tasks.CountDocuments(ctx, query)
	if err != nil {
		return nil, 0, err
	}

	return tasks, total, nil
}

func (r *Repository) GetQueueLength(ctx context.Context) (int64, error) {
	return r.tasks.CountDocuments(ctx, bson.M{"status": models.StatusQueued})
}

func (r *Repository) Close(ctx context.Context) error {
	return r.client.Disconnect(ctx)
}