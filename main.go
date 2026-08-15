package main

import (
	"context"
	"fmt"
	"net/http"
	"time"

	"HugoMarx/redis-stampede/stampeder"

	"github.com/redis/go-redis/v9"
)

var (
	ctx       = context.Background()
	rdsClient = redis.NewClient(&redis.Options{
		Addr:     "localhost:6379",
		Password: "",
		DB:       0,
		Protocol: 2,
	})
	lockTTL = time.Second * 10
)

func main() {
	err := rdsClient.Set(ctx, "connection_status", "1", 0).Err()
	if err != nil {
		fmt.Println("Connection failure.")
		panic(err.Error())
	}

	_, err = rdsClient.Get(ctx, "connection_status").Result()
	if err != nil {
		panic(err.Error())
	}

	fmt.Println("Connected to Redis !")

	http.HandleFunc("/data", dataHandler)
	go func() {
		err := http.ListenAndServe(":8080", nil)
		if err != nil {
			panic(err.Error())
		}
	}()

	go stampeder.Release()
	stampeder.LoadWaitGroup(50)

	keys, _ := rdsClient.Keys(ctx, "*").Result()
	fmt.Println("=== Contenu du cache ===")
	for _, k := range keys {
		val, _ := rdsClient.Get(ctx, k).Result()
		fmt.Println(k, "=", val)
	}
}

func slowFetch(key string, val string, ms int64) string {
	time.Sleep(time.Millisecond * time.Duration(ms))
	fmt.Println("Slow Fetched", key, "=", val, time.Now().Format(time.TimeOnly))
	return val
}

func dataHandler(w http.ResponseWriter, req *http.Request) {
	for k, v := range req.URL.Query() {
		_, err := rdsClient.Get(ctx, k).Result()
		if err == redis.Nil {
			lockKey := "lock:" + k
			acquired, err := rdsClient.SetNX(ctx, lockKey, "1", lockTTL).Result()
			if err != nil {
				panic("Error while acquiring lock" + err.Error())
			}

			if acquired {
				fmt.Printf("Key '%s' not found, acquiring ...\n", k)
				defer rdsClient.Del(ctx, lockKey)
				val := slowFetch(k, v[0], 2000)
				rdsClient.Set(ctx, k, val, 10*time.Second)
			} else {
				_, err = pollCache(ctx, k, time.Millisecond*100, time.Second*30)
				if err != nil {
					panic("Polling timeout")
				}
			}
		} else {
			fmt.Println("Cache is still warm !")
		}
	}
}

func pollCache(ctx context.Context, cacheKey string, interval time.Duration, timeout time.Duration) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-ticker.C:
			val, err := rdsClient.Get(ctx, cacheKey).Result()
			if err != redis.Nil {
				return val, err
			}
		}
	}
}
