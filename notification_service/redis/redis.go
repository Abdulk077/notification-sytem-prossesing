package redis
import (
	"context"
	"fmt"
	"log"
	"strconv"
	"strings"
	"notification-service/models"

	goredis "github.com/redis/go-redis/v9"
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
var ctx = context.Background()

type RedisClient struct {
	client *goredis.Client
}
var batchScript = goredis.NewScript(`
	for i = 1, #KEYS, 2 do
		local n = redis.call('INCR', KEYS[i])
		if n == 1 then
			redis.call('SET', KEYS[i+1], '1', 'EX', 60)
		end
	end
	return 1
`)

func NewRedisClient() *RedisClient {
	client := goredis.NewClient(&goredis.Options{
		Addr: "localhost:6379",
	})

	if err := client.Ping(ctx).Err(); err != nil {
		log.Fatal("Redis connection failed:", err)
	}

	log.Println("Redis connected")
	return &RedisClient{client: client}
}

func TempKey(likedTo, postID string) string {
	return fmt.Sprintf("temp:likes:%s:%s", likedTo, postID)
}

func TimerKey(likedTo, postID string) string {
	return TempKey(likedTo, postID) + ":timer"
}

func MainKey(likedTo, postID string) string {
	return fmt.Sprintf("likes:%s:%s", likedTo, postID)
}

// lua script - set TTL only once on first like, just INCR after that
var incrTempScript = goredis.NewScript(`
	local count = redis.call('INCR', KEYS[1])
	if count == 1 then
		redis.call('SET', KEYS[2], '1', 'EX', tonumber(ARGV[1]))
	end
	return count
`)

func (r *RedisClient) IncrTempLikes(likedTo, postID string) error {
	countKey := TempKey(likedTo, postID)
	timerKey := TimerKey(likedTo, postID)

	// atomic lua:
	// INCR count key (no TTL ever)
	// if count == 1 (first like) → SET timer key with TTL 60s
	// timer key never reset after first like
	return incrTempScript.Run(ctx, r.client, []string{countKey, timerKey}, 60).Err()
}

func (r *RedisClient) MoveToMainCounter(timerKey string) error {
	countKey := strings.TrimSuffix(timerKey, ":timer")

	// count key is still alive - only timer expired
	val, err := r.client.Get(ctx, countKey).Result()
	if err != nil {
		return fmt.Errorf("count key not found: %s", countKey)
	}

	count, err := strconv.ParseInt(val, 10, 64)
	if err != nil {
		return err
	}

	parts := strings.Split(countKey, ":")
	if len(parts) != 4 {
		return fmt.Errorf("invalid key format: %s", countKey)
	}

	likedTo := parts[2]
	postID := parts[3]
	mainKey := MainKey(likedTo, postID)

	pipe := r.client.Pipeline()
	pipe.IncrBy(ctx, mainKey, count)
	pipe.Del(ctx, countKey)
	_, err = pipe.Exec(ctx)
	return err
}

func (r *RedisClient) IncrTempLikesBatch(events []models.Event) error {
	keys := make([]string, 0, len(events)*2)
	for _, e := range events {
		keys = append(keys, TempKey(e.LikedTo, e.PostID))
		keys = append(keys, TimerKey(e.LikedTo, e.PostID))
	}
	return batchScript.Run(ctx, r.client, keys).Err()
}
func (r *RedisClient) GetMainLikes(likedTo, postID string) (int64, error) {
	key := MainKey(likedTo, postID)
	return r.client.Get(ctx, key).Int64()
}

func (r *RedisClient) Client() *goredis.Client {
	return r.client
}