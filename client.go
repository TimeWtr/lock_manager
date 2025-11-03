package locker

import (
	"context"
	"fmt"
	"time"

	"github.com/go-redsync/redsync/v4"
	"github.com/go-redsync/redsync/v4/redis/goredis/v9"
	red "github.com/redis/go-redis/v9"
)

// initClient 初始化单机客户端
func initClient(client *red.Client) (*redsync.Redsync, error) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := client.Ping(ctx).Err(); err != nil {
		return nil, fmt.Errorf("failed to connect to redis, err: %w", err)
	}
	fmt.Println("✓ 单个Redis节点连接成功")

	return redsync.New(goredis.NewPool(client)), nil
}

// initClusterClient 初始化集群客户端
func initClusterClient(client *red.ClusterClient) (*redsync.Redsync, error) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := client.Ping(ctx).Err(); err != nil {
		return nil, fmt.Errorf("failed to connect to redis, err: %w", err)
	}
	
	return redsync.New(goredis.NewPool(client)), nil
}
