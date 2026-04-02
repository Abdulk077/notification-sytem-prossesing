package worker

import (
	"context"
	"log"
	"notification-service/redis"
	"strings"
)

type SideWorker struct {
	rdb *redis.RedisClient
}

func NewSideWorker(rdb *redis.RedisClient) *SideWorker {
	return &SideWorker{rdb: rdb}
}

func (sw *SideWorker) Start() {
	log.Println("Side worker started, listening for expired keys...")

	pubsub := sw.rdb.Client().PSubscribe(context.Background(), "__keyevent@0__:expired")
	defer pubsub.Close()

	for msg := range pubsub.Channel() {
		key := msg.Payload

		if !strings.HasPrefix(key, "temp:likes:") {
			continue
		}
		if !strings.HasSuffix(key, ":timer") {
			continue
		}

		log.Printf("Side worker → timer expired: %s\n", key)

		if err := sw.rdb.MoveToMainCounter(key); err != nil {
			log.Printf("Side worker error: %v\n", err)
			continue
		}

		likedTo, postID := ParseKeyParts(key)

		mainCount, err := sw.rdb.GetMainLikes(likedTo, postID)
		if err != nil {
			log.Printf("Side worker error getting main likes: %v\n", err)
			continue
		}

		log.Printf("NOTIFICATION → user %s got %d total likes on post %s\n",
			likedTo, mainCount, postID)
	}
}