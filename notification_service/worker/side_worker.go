package worker

import (
	"context"
	"time"
	"fmt"
	"log"
	"notification-service/redis"
	"strconv"
	"strings"
)
var ctx = context.Background()
type SideWorker struct {
	rdb *redis.RedisClient
}

func NewSideWorker(rdb *redis.RedisClient) *SideWorker {
	return &SideWorker{rdb: rdb}
}

func (sw *SideWorker) Start() {
	log.Println("Side worker started...")
	
	ticker := time.NewTicker(20 * time.Second)
	for range ticker.C {
		sw.flushAllTempKeys()
	}
}

func (sw *SideWorker) flushAllTempKeys() {
	keys, _ := sw.rdb.Client().Keys(ctx, "temp:likes:*").Result()
	for _, key := range keys {
		val, err := sw.rdb.Client().GetDel(ctx, key).Result()
		if err != nil {
			continue
		}
		count, _ := strconv.ParseInt(val, 10, 64)
		parts := strings.Split(key, ":")
		if len(parts) != 4 {
			continue
		}
		likedTo := parts[2]
		postID := parts[3]
		mainKey := fmt.Sprintf("likes:%s:%s", likedTo, postID)
		sw.rdb.Client().IncrBy(ctx, mainKey, count)
		log.Printf("NOTIFICATION → user %s got %d new likes on post %s\n", likedTo, count, postID)
	}
}