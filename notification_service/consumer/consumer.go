package consumer

import (
	"context"
	"encoding/json"
	"log"
	"notification-service/worker"
	"time"
	"notification-service/models"

	kafka "github.com/segmentio/kafka-go"
)

type Consumer struct {
	reader *kafka.Reader
	wp     *worker.WorkerPool
}

func NewConsumer(wp *worker.WorkerPool) *Consumer {
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:        []string{"localhost:9092"},
		Topic:          "social_likes",
		GroupID:        "notification-service",
		MinBytes:       1,
		MaxBytes:       20e6,
		MaxWait:        10 * time.Millisecond,
		CommitInterval: time.Second,
	})

	return &Consumer{reader: reader, wp: wp}
}
func (c *Consumer) Start() error {
	log.Println("Consumer started, reading from social_likes...")

	for {
		msg, err := c.reader.FetchMessage(context.Background())
		if err != nil {
			log.Println("Error fetching message:", err)
			continue
		}

		var event models.Event
		if err := json.Unmarshal(msg.Value, &event); err != nil {
			continue
		}

		c.wp.Submit(event)
	}
}
