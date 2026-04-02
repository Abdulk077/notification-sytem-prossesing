package main

import (
	"log"
	"notification-service/consumer"
	"notification-service/redis"
	"notification-service/worker"
)

func main() {
	log.Println("Starting notification service...")

	rdb := redis.NewRedisClient()

	sw := worker.NewSideWorker(rdb)
	go sw.Start()

	wp := worker.NewWorkerPool(2, rdb)
	wp.Start()

	c := consumer.NewConsumer(wp)
	if err := c.Start(); err != nil {
		log.Fatal("Consumer error:", err)
	}
}