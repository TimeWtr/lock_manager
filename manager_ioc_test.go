package locker

import (
	"context"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/TimeWtr/lock_manager/pkg/logger"
	"github.com/panjf2000/ants/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

func initZapLogger() logger.Logger {
	lg, _ := zap.NewProduction()
	return logger.NewZapLogger(lg)
}

// IntegrationConfig 集成测试配置
type IntegrationConfig struct {
	Address       []string
	RedisPassword string
	RedisDB       int
}

func createManagerWithRealRedis(t *testing.T) (*NodeLockManager, error) {
	cfg := &ManagerConfig{
		Prefix:          "itest",
		NodeID:          "itest",
		RefreshInterval: 20 * time.Millisecond,
		ShardCount:      32,
		ShardWorkers:    50,
		QueueSize:       5000,
		MaxLocks:        100000,
		BatchSize:       100,
	}
	client := redis.NewClusterClient(&redis.ClusterOptions{
		Addrs: []string{
			"127.0.0.1:7001",
			"127.0.0.1:7002",
			"127.0.0.1:7003",
			"127.0.0.1:7004",
			"127.0.0.1:7005",
			"127.0.0.1:7006",
			"127.0.0.1:7007",
			"127.0.0.1:7008",
			"127.0.0.1:7009",
		},
		Password:     "test",
		DialTimeout:  5 * time.Second,
		ReadTimeout:  5 * time.Second,
		WriteTimeout: 5 * time.Second,
	})

	lg := initZapLogger()
	return NewNodeLockManagerWithCluster(cfg, lg, client)
}

// GetTestConfig 获取集成测试配置
func GetTestConfig() *IntegrationConfig {
	// 从环境变量读取配置，支持CI/CD环境
	password := getEnv("REDIS_PASSWORD", "test")
	db := 0

	return &IntegrationConfig{
		Address: []string{
			"127.0.0.1:7001",
			"127.0.0.1:7002",
			"127.0.0.1:7003",
		},
		RedisPassword: password,
		RedisDB:       db,
	}
}

// CreateRedisClusterClient 创建Redis集群客户端
func CreateRedisClusterClient(cfg *IntegrationConfig) *redis.ClusterClient {
	return redis.NewClusterClient(&redis.ClusterOptions{
		Addrs:    cfg.Address,
		Password: cfg.RedisPassword,
	})
}

// SetupIntegrationTest 集成测试前置设置
func SetupIntegrationTest(t *testing.T) *redis.ClusterClient {
	cfg := GetTestConfig()
	client := CreateRedisClusterClient(cfg)

	// 测试Redis连接
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := client.Ping(ctx).Err(); err != nil {
		t.Skipf("Redis连接失败，跳过集成测试: %v", err)
	}

	// 清理测试数据
	cleanTestData(t, client)

	return client
}

// CleanupIntegrationTest 集成测试后置清理
func CleanupIntegrationTest(t *testing.T, client *redis.ClusterClient) {
	cleanTestData(t, client)
	if err := client.Close(); err != nil {
		t.Logf("关闭Redis连接时出错: %v", err)
	}
}

func cleanTestData(t *testing.T, client *redis.ClusterClient) {
	ctx := context.Background()
	// 删除测试相关的key
	keys, err := client.Keys(ctx, "*itest*").Result()
	if err == nil {
		for _, key := range keys {
			client.Del(ctx, key)
		}
	}

	keys, err = client.Keys(ctx, "*conc*").Result()
	if err == nil {
		for _, key := range keys {
			client.Del(ctx, key)
		}
	}

	keys, err = client.Keys(ctx, "*renew*").Result()
	if err == nil {
		for _, key := range keys {
			client.Del(ctx, key)
		}
	}
}

func getEnv(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}

// TestNodeLockManagerIntegration 集成测试主函数
func TestNodeLockManagerIntegration(t *testing.T) {
	// 检查是否跳过集成测试
	if testing.Short() {
		t.Skip("跳过集成测试，使用 -short 参数")
	}

	// 设置集成测试环境
	redisClient := SetupIntegrationTest(t)
	defer CleanupIntegrationTest(t, redisClient)

	t.Run("基本锁获取和释放-集成测试", func(t *testing.T) {
		testBasicLockOperations(t)
	})

	t.Run("并发锁操作-集成测试", func(t *testing.T) {
		testConcurrentLockOperations(t)
	})

	t.Run("锁续约测试-集成测试", func(t *testing.T) {
		testLockRenewal(t)
	})

	t.Run("最大锁数量限制-集成测试", func(t *testing.T) {
		testMaxLocksLimit(t)
	})

	t.Run("分片存储操作-集成测试", func(t *testing.T) {
		testShardedOperations(t)
	})

	t.Run("管理器停止后的行为-集成测试", func(t *testing.T) {
		testManagerStopBehavior(t)
	})
}

func testBasicLockOperations(t *testing.T) {
	// 使用真实Redis客户端创建管理器
	manager, err := createManagerWithRealRedis(t)
	require.NoError(t, err)
	require.NotNil(t, manager)
	defer manager.Stop()

	resource := "integration-test-resource"
	expiration := time.Second * 5

	// 测试回调通道
	callbackChan := make(chan bool, 1)
	callback := func(key string, err error) {
		callbackChan <- true
	}

	// 获取锁
	lock, err := manager.Acquire(context.Background(), resource, expiration, callback)
	assert.NoError(t, err)
	assert.NotEqual(t, lock.Key, "")
	assert.NotEqual(t, lock.Token, "")

	// 验证锁已成功获取（尝试获取同一资源的锁应该失败）
	secondCallback := func(key string, err error) {}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_, err = manager.Acquire(ctx, resource, time.Second*5, secondCallback)
	assert.Error(t, err, "应该无法重复获取同一资源的锁")
	time.Sleep(30 * time.Second)

	// 释放锁
	err = manager.Release(context.Background(), resource, lock.Token)
	assert.NoError(t, err)

	// 现在应该能再次获取锁
	lock1, err1 := manager.Acquire(context.Background(), resource, time.Second*5, secondCallback)
	assert.NoError(t, err1)
	assert.NotEqual(t, lock1.Key, "")
	assert.NotEqual(t, lock1.Token, "")

	// 清理
	err = manager.Release(context.Background(), lock1.Key, lock1.Token)
	assert.NoError(t, err)
}

func testConcurrentLockOperations(t *testing.T) {
	manager, err := createManagerWithRealRedis(t)
	require.NoError(t, err)
	require.NotNil(t, manager)
	defer manager.Stop()

	const numGoroutines = 10
	const resourcePrefix = "concurrent-resource-"

	var wg sync.WaitGroup
	var errorMutex sync.Mutex
	errors := make([]error, 0)

	// 并发获取和释放锁
	for i := 0; i < numGoroutines; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()

			resource := fmt.Sprintf("%s%d", resourcePrefix, id)
			expiration := time.Second * 3

			callback := func(key string, err error) {
				// 回调处理
			}

			// 获取锁
			lock, err := manager.Acquire(context.Background(), resource, expiration, callback)
			if err != nil {
				errorMutex.Lock()
				errors = append(errors, fmt.Errorf("goroutine %d failed to acquire lock: %w", id, err))
				errorMutex.Unlock()
				return
			}
			assert.NotEqual(t, lock.Key, "")
			assert.NotEqual(t, lock.Token, "")

			// 短暂持有锁模拟业务操作
			time.Sleep(time.Second * 5)

			// 释放锁
			err = manager.Release(context.Background(), resource, lock.Token)
			if err != nil {
				errorMutex.Lock()
				errors = append(errors, fmt.Errorf("goroutine %d failed to release lock: %w", id, err))
				errorMutex.Unlock()
				return
			}
		}(i)
	}

	wg.Wait()

	// 检查是否有错误
	assert.Empty(t, errors, "并发操作中发生错误: %v", errors)
}

func testLockRenewal(t *testing.T) {
	manager, err := createManagerWithRealRedis(t)
	require.NoError(t, err)
	require.NotNil(t, manager)
	defer manager.Stop()

	resource := "renewal-test-resource"
	expiration := time.Second * 3

	callbackCalled := make(chan bool, 1)
	callback := func(key string, err error) {
		callbackCalled <- true
	}

	// 获取锁
	lock, err := manager.Acquire(context.Background(), resource, expiration, callback)
	assert.NoError(t, err)
	assert.NotEqual(t, lock.Key, "")
	assert.NotEqual(t, lock.Token, "")

	// 等待一段时间让续约机制运行（超过初始过期时间）
	time.Sleep(10 * time.Second)

	// 检查锁是否仍然有效
	secondCallback := func(key string, err error) {}
	secondAcquireCtx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	_, err = manager.Acquire(secondAcquireCtx, resource, time.Second, secondCallback)
	assert.Error(t, err, "锁应该仍在续约中，无法重复获取")

	// 释放锁
	err = manager.Release(context.Background(), lock.Key, lock.Token)
	assert.NoError(t, err)
}

func testMaxLocksLimit(t *testing.T) {
	maxLocks := 100000
	manager, err := createManagerWithRealRedis(t)
	require.NoError(t, err)
	require.NotNil(t, manager)
	defer manager.Stop()

	// 尝试获取超过最大数量的锁
	resources := make([]string, maxLocks+2)
	for i := 0; i < maxLocks+2; i++ {
		resources[i] = fmt.Sprintf("limited-resource-%d", i)
	}

	locks := make([]Lock, 0, maxLocks+2)
	acquiredCount := 0
	p, err := ants.NewPool(200)
	assert.NoError(t, err)
	defer p.Release()
	for i, resource := range resources {
		err = p.Submit(func() {
			resource := resource
			expiration := time.Second * 5
			callback := func(key string, err error) {}

			lock, err := manager.Acquire(context.Background(), resource, expiration, callback)
			if i <= maxLocks {
				assert.NoError(t, err, "前%d个锁应该获取成功", maxLocks)
				if err == nil {
					acquiredCount++
				} else {
					t.Logf("获取锁失败: %s", resource)
				}
				locks = append(locks, lock)
			} else {
				assert.Error(t, err, "超过最大锁数量应该获取失败")
			}
		})
		if err != nil {
			t.Logf("提交任务失败: %v", err)
		}
	}

	time.Sleep(time.Minute * 5)
	// 清理
	for _, lock := range locks {
		err = manager.Release(context.Background(), lock.Key, lock.Token)
		assert.NoError(t, err)
	}
}

func testShardedOperations(t *testing.T) {
	manager, err := createManagerWithRealRedis(t)
	require.NoError(t, err)
	require.NotNil(t, manager)
	defer manager.Stop()

	resources := []string{
		"resource-a", "resource-b", "resource-c", "resource-d", "resource-e",
	}

	// 获取所有锁
	locks := make([]Lock, 0, len(resources))
	for _, resource := range resources {
		callback := func(key string, err error) {}
		lock, err := manager.Acquire(context.Background(), resource, time.Second, callback)
		assert.NoError(t, err, "获取锁失败: %s", resource)
		assert.NotEqual(t, lock.Key, "")
		assert.NotEqual(t, lock.Token, "")
		locks = append(locks, lock)
	}

	// 验证无法再次获取这些资源的锁
	for _, resource := range resources {
		callback := func(key string, err error) {}
		ctx, cancel := context.WithTimeout(context.Background(), time.Millisecond*100)
		lock, err := manager.Acquire(ctx, resource, time.Millisecond*100, callback)
		cancel()
		assert.Error(t, err, "应该无法重复获取锁: %s", resource)
		assert.Equal(t, lock.Key, "")
		assert.Equal(t, lock.Token, "")
	}

	time.Sleep(time.Second * 5)

	// 释放所有锁
	for _, lock := range locks {
		err = manager.Release(context.Background(), lock.Key, lock.Token)
		assert.NoError(t, err, "释放锁失败: %s", lock.Key)
	}
}

func testManagerStopBehavior(t *testing.T) {
	manager, err := createManagerWithRealRedis(t)
	require.NoError(t, err)
	require.NotNil(t, manager)

	// 停止管理器
	manager.Stop()

	// 尝试获取锁应该失败
	callback := func(key string, err error) {}
	lock, err := manager.Acquire(context.Background(), "test-resource", time.Second, callback)
	assert.Error(t, err)
	assert.Equal(t, lock.Key, "")
	assert.Equal(t, lock.Token, "")

	// 尝试释放锁也应该失败
	err = manager.Release(context.Background(), lock.Key, lock.Token)
	assert.Error(t, err)
}
