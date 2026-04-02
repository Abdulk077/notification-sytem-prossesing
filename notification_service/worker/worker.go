package worker

import (
	"log"
	"notification-service/redis"
	"strings"
)

type Event struct {
	EventID   string `json:"event_id"`
	EventType string `json:"event_type"`
	Version   string `json:"version"`
	Timestamp string `json:"timestamp"`
	PostID    string `json:"post_id"`
	LikedBy   string `json:"liked_by"`
	LikedTo   string `json:"liked_to"`
}

type WorkerPool struct {
	numWorkers int
	jobs       chan Event
	rdb        *redis.RedisClient
}

func NewWorkerPool(numWorkers int, rdb *redis.RedisClient) *WorkerPool {
	return &WorkerPool{
		numWorkers: numWorkers,
		jobs:       make(chan Event, 100000),
		rdb:        rdb,
	}
}

func (wp *WorkerPool) Start() {
	go wp.runWorker(1)
	log.Println("Worker started")
}

func (wp *WorkerPool) Submit(event Event) {
	wp.jobs <- event
}

func (wp *WorkerPool) runWorker(id int) {
	for event := range wp.jobs {
		wp.rdb.IncrTempLikes(event.LikedTo, event.PostID)
	}
}

func ParseKeyParts(key string) (likedTo, postID string) {
	key = strings.TrimSuffix(key, ":timer")
	parts := splitKey(key)
	if len(parts) == 4 {
		return parts[2], parts[3]
	}
	return "", ""
}

func splitKey(key string) []string {
	result := []string{}
	current := ""
	for _, c := range key {
		if c == ':' {
			result = append(result, current)
			current = ""
		} else {
			current += string(c)
		}
	}
	result = append(result, current)
	return result
}