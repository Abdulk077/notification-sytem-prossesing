package worker

import (
	"log"
	"notification-service/redis"
	"notification-service/models"
	"strings"
	"time"
	"sync/atomic"
)
var totalFlushed int64

type WorkerPool struct {
	numWorkers int
	//batch      []Event
	jobs       chan models.Event
	rdb        *redis.RedisClient
}

func NewWorkerPool(numWorkers int, rdb *redis.RedisClient) *WorkerPool {
	return &WorkerPool{
		numWorkers: numWorkers,
	//	batch : make([]Event, 0, 100),
		jobs:       make(chan models.Event, 100000),
		rdb:        rdb,
	}
}


func (wp *WorkerPool) Start() {
	for i := 0; i < wp.numWorkers; i++ {
		go wp.runWorker(i + 1)
	}
	log.Printf("Worker pool started with %d workers\n", wp.numWorkers)
}
func (wp *WorkerPool) Submit(event models.Event) {
	wp.jobs <- event
}

func (wp *WorkerPool) runWorker(id int) {
	batch := make([]models.Event, 0, 1000000)
	ticker := time.NewTicker(1 * time.Millisecond)
	defer ticker.Stop()

	flush := func() {
		if len(batch) == 0 {
			return
		}
		if err := wp.rdb.IncrTempLikesBatch(batch); err != nil {
			log.Printf("Worker error: %v\n", err)
		}
		atomic.AddInt64(&totalFlushed, int64(len(batch)))
		total := atomic.LoadInt64(&totalFlushed)
		if total % 10000 == 0 {
			log.Printf("Total events flushed: %d\n", total)
		}
		batch = batch[:0]
	}
	for {
		select {
		case event := <-wp.jobs:
			batch = append(batch, event)
			if len(batch) >= 100 {
				flush()
			}
		case <-ticker.C:
			flush()
		}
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