package main

import (
	"context"
	"log"
	"os"
	"time"

	"github.com/redis/go-redis/v9"
)

func main() {
	addr := os.Getenv("REDIS_ADDR")
	if addr == "" {
		addr = "localhost:6379"
	}

	rdb := redis.NewClient(&redis.Options{
		Addr: addr,
	})
	defer rdb.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	pong, err := rdb.Ping(ctx).Result()
	if err != nil {
		log.Fatalf("ping failed: %v", err)
	}
	log.Printf("connection OK: %s", pong)

	if err := rdb.Set(ctx, "job-scheduler:dbtest", "ok", time.Minute).Err(); err != nil {
		log.Fatalf("set failed: %v", err)
	}

	val, err := rdb.Get(ctx, "job-scheduler:dbtest").Result()
	if err != nil {
		log.Fatalf("get failed: %v", err)
	}
	log.Printf("round-trip value: %s", val)
}
