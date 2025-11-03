package locker

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/TimeWtr/lock_manager/pkg/hash"
	"github.com/TimeWtr/lock_manager/pkg/logger"
	"github.com/go-redsync/redsync/v4"
	"github.com/google/uuid"
	"github.com/panjf2000/ants/v2"
	"github.com/redis/go-redis/v9"
)

var ErrLockExisted = errors.New("lock already exists")

type NodeLockManager struct {
	// 锁的本地存储器
	store *LocalShardStore
	// 配置信息
	cfg *ManagerConfig
	// 并发控制
	wg *sync.WaitGroup
	// 状态
	status atomic.Bool
	// 上下文
	ctx context.Context
	// 级联取消
	cancel context.CancelFunc
	// 日志
	l logger.Logger
}

// NewNodeLockManagerWithCluster 创建一个锁管理器，基于Redis集群客户端
func NewNodeLockManagerWithCluster(cfg *ManagerConfig, l logger.Logger, client redis.Cmdable) (*NodeLockManager, error) {
	rs, err := initClusterClient(client.(*redis.ClusterClient))
	if err != nil {
		return nil, fmt.Errorf("fail to initialize local store, err: %w", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	lm := &NodeLockManager{
		cfg:    cfg,
		wg:     &sync.WaitGroup{},
		ctx:    ctx,
		cancel: cancel,
		l:      l,
	}

	lm.l.Info("Start alloc local shard store...")
	// 初始化分片管理器
	store, err := newLocalShardStore(ctx, lm.wg, l, cfg, rs)
	if err != nil {
		lm.l.Error("Failed to alloc local shard store", logger.StringField("error", err.Error()))
		return nil, err
	}
	lm.l.Info("Alloc local shard store success")

	lm.store = store
	lm.status.Store(ManagerStatusRunning.Bool())

	return lm, nil
}

// NewNodeLockManagerWithClient 创建一个锁管理器，基于单机的Redis客户端
func NewNodeLockManagerWithClient(cfg *ManagerConfig, l logger.Logger, client redis.Cmdable) (*NodeLockManager, error) {
	ctx, cancel := context.WithCancel(context.Background())
	lm := &NodeLockManager{
		cfg:    cfg,
		wg:     &sync.WaitGroup{},
		ctx:    ctx,
		cancel: cancel,
		l:      l,
	}

	rs, err := initClient(client.(*redis.Client))
	if err != nil {
		return nil, fmt.Errorf("fail to initialize local store, err: %w", err)
	}

	lm.l.Info("Start alloc local shard store...")
	// 初始化分片管理器
	store, err := newLocalShardStore(ctx, lm.wg, l, cfg, rs)
	if err != nil {
		lm.l.Error("Failed to alloc local shard store", logger.StringField("error", err.Error()))
		return nil, err
	}
	lm.l.Info("Alloc local shard store success")

	lm.store = store
	lm.status.Store(ManagerStatusRunning.Bool())

	return lm, nil
}

func (lm *NodeLockManager) Acquire(ctx context.Context, resource string, expiration time.Duration, callback CallBackFunc) (Lock, error) {
	if lm.status.Load() != ManagerStatusRunning.Bool() {
		return Lock{}, errors.New("locker manager is not running")
	}

	return lm.store.acquire(ctx, resource, expiration, callback)
}

func (lm *NodeLockManager) Release(ctx context.Context, key, token string) error {
	if lm.status.Load() != ManagerStatusRunning.Bool() {
		return errors.New("locker manager is not running")
	}

	return lm.store.release(ctx, key, token)
}

func (lm *NodeLockManager) Stop() {
	if !lm.status.CompareAndSwap(ManagerStatusRunning.Bool(), ManagerStatusStopped.Bool()) {
		return
	}

	// 级联删除并等待所有的goroutine清理完成
	lm.cancel()
	lm.wg.Wait()
	lm.l.Info("Stop locker manager success")
}

// LocalShardStore 锁的本地分片存储器
type LocalShardStore struct {
	// 前缀
	prefix string
	// 分片数量
	shardCount int
	// 本节点管理器中所有的分片
	shards []*Shard
	// 续约的批次
	batchSize int
	// 并发控制
	wg *sync.WaitGroup
	// worker数量
	workers int
	// 现在已经申请的分布式锁的数量
	currLocks atomic.Int32
	// 最大的分布式锁的数量
	maxLocks int32
	// 日志
	l logger.Logger
	// 定时器的时间间隔
	interval time.Duration
}

func newLocalShardStore(ctx context.Context, wg *sync.WaitGroup, l logger.Logger, cfg *ManagerConfig, rs *redsync.Redsync) (*LocalShardStore, error) {
	if cfg == nil {
		return nil, errors.New("config is nil")
	}

	shards := make([]*Shard, cfg.ShardCount)
	lss := &LocalShardStore{
		prefix:     cfg.Prefix,
		shardCount: cfg.ShardCount,
		shards:     shards,
		wg:         wg,
		workers:    cfg.ShardWorkers,
		maxLocks:   int32(cfg.MaxLocks),
		l:          l,
		interval:   cfg.RefreshInterval,
	}

	lss.l.Debug("config message", logger.StringField("config", fmt.Sprintf("%+v", cfg)))

	// 分配分片区
	if err := lss.alloc(ctx, rs); err != nil {
		l.Error("Failed to alloc local shard store", logger.StringField("error", err.Error()))
		return nil, fmt.Errorf("failed to allocate shards: %w", err)
	}

	return lss, nil
}

func (ls *LocalShardStore) alloc(ctx context.Context, rs *redsync.Redsync) error {
	for i := range ls.shards {
		shard, err := newShard(ctx, rs, ls.wg, ls.workers, ls.interval, ls.l)
		if err != nil {
			return fmt.Errorf("failed to alloc shard, err: %w", err)
		}

		ls.shards[i] = shard
	}

	return nil
}

func (ls *LocalShardStore) acquire(ctx context.Context, key string, expiration time.Duration, callback CallBackFunc) (Lock, error) {
	for {
		curr := ls.currLocks.Load()
		if curr > ls.maxLocks {
			return Lock{}, errors.New("max locks exceeded")
		}

		if ls.currLocks.CompareAndSwap(curr, curr+1) {
			break
		}
	}
	
	index, err := hash.GetShardIndex(ls.getKey(key), ls.shardCount)
	if err != nil {
		return Lock{}, fmt.Errorf("failed to acquire shard index, err: %w", err)
	}

	shard := ls.shards[index]
	return shard.acquire(ctx, key, expiration, callback)
}

func (ls *LocalShardStore) release(ctx context.Context, key, token string) error {
	defer ls.currLocks.Add(-1)
	index, err := hash.GetShardIndex(ls.getKey(key), ls.shardCount)
	if err != nil {
		return fmt.Errorf("failed to acquire shard index, err: %w", err)
	}
	shard := ls.shards[index]
	return shard.release(ctx, key, token)
}

func (ls *LocalShardStore) getKey(key string) string {
	return fmt.Sprintf("%s:%s", ls.prefix, key)
}

type Shard struct {
	rs *redsync.Redsync
	// 分片标识
	shardID string
	// 锁条目的优先级队列
	q *RefreshPriorityQueue
	// 映射关系
	m map[string]*MutexEntry
	// 锁保护
	mu sync.Mutex
	// 池化控制分片的worker数量
	pool *ants.Pool
	// 全局的并发控制
	wg *sync.WaitGroup
	// 分片级别的并发控制
	shardWg sync.WaitGroup
	// 日志
	l logger.Logger
	// 定时器
	ticker *time.Ticker
}

func newShard(ctx context.Context, rs *redsync.Redsync, wg *sync.WaitGroup,
	workers int, interval time.Duration, l logger.Logger) (*Shard, error) {
	pool, err := ants.NewPool(workers)
	if err != nil {
		return nil, fmt.Errorf("failed to initialize shard pool, err: %w", err)
	}

	shard := &Shard{
		rs:      rs,
		shardID: uuid.New().String(),
		m:       make(map[string]*MutexEntry),
		q:       newRefreshPriorityQueue(),
		pool:    pool,
		wg:      wg,
		l:       l,
		ticker:  time.NewTicker(interval),
	}

	shard.wg.Add(2)
	go shard.refreshLoop(ctx)
	go shard.guard(ctx)

	return shard, nil
}

func (s *Shard) acquire(ctx context.Context, key string, expiration time.Duration, callback CallBackFunc) (Lock, error) {
	mutex := s.rs.NewMutex(key,
		redsync.WithTries(20),
		redsync.WithRetryDelay(time.Second),
		redsync.WithDriftFactor(0.001),
		redsync.WithExpiry(expiration))
	if err := mutex.LockContext(ctx); err != nil {
		return Lock{}, fmt.Errorf("failed to acquire lock, err: %w", err)
	}
	s.l.Info("Acquire lock success", logger.StringField("key", key))

	// 刷新时间设计为1/2的过期时间
	now := time.Now().UnixMilli()
	ttl := expiration.Milliseconds()
	nextRefreshAt := time.Now().UnixMilli() + ttl/2
	token := mutex.Value()

	s.mu.Lock()
	defer s.mu.Unlock()
	s.q.Push(key, nextRefreshAt)

	s.m[key] = &MutexEntry{
		key:           key,
		mu:            mutex,
		token:         token,
		cb:            callback,
		acquiredAt:    now,
		ttl:           ttl,
		nextRefreshAt: nextRefreshAt,
	}

	s.l.Info("Add lock entry", logger.StringField("key", key))

	return Lock{Key: key, Token: token}, nil
}

// release 释放只是本地删除锁的映射关系，并不一定会直接去释放真正的分布式锁
// 而是依赖于锁的过期时间，如果锁的过期时间大于5秒钟且当前时间小于刷新时间时直接
// 释放该锁，不满足则直接以来锁的过期时间。
func (s *Shard) release(ctx context.Context, key, token string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	entry, exist := s.m[key]
	if !exist || entry == nil {
		return nil
	}

	// token必须是完全一致的，确保只有持有者可以进行释放
	if entry.token != token {
		return fmt.Errorf("token mismatch, key: %s, token: %s", key, token)
	}

	delete(s.m, key)
	s.q.Remove(key)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	maxRetries := 3
	baseDelay := time.Millisecond * 10
	for i := 0; i < maxRetries; i++ {
		ok, err := entry.mu.UnlockContext(ctx)
		if err == nil && ok {
			s.l.Info("Release lock success", logger.StringField("key", key))
			return nil
		}

		delay := baseDelay * time.Duration(1<<uint(i))
		select {
		case <-ctx.Done():
			return fmt.Errorf("failed to release lock, err: %w", err)
		case <-time.After(delay):
			continue
		}
	}

	return nil
}

// guard 守护协程，主要用于处理分布式锁异常过期，但是本地管理器还没有删除的情况
func (s *Shard) guard(ctx context.Context) {
	defer s.wg.Done()

	checkBatchSize := 50
	ticker := time.NewTicker(time.Second * 5)
	for range ticker.C {
		select {
		case <-ctx.Done():
			return
		default:
			batch := make([]*MutexRefreshTask, 0, checkBatchSize)
			s.mu.Lock()
			for key, entry := range s.m {
				// 过期10秒钟了但是本地的锁管理器还保存的，需要立即删除
				if entry.nextRefreshAt+time.Second.Milliseconds()*10 < time.Now().UnixMilli() {
					s.l.Info("delete lock expired", logger.StringField("key", key))
					delete(s.m, key)
					s.safeCallback(entry.cb, entry.key, ErrLockExisted)
				}

				if len(batch) >= checkBatchSize {
					break
				}
			}
			s.mu.Unlock()
		}
	}
}

func (s *Shard) refreshLoop(ctx context.Context) {
	s.l.Info("Starting refresh loop", logger.StringField("shardID", s.shardID))
	defer s.wg.Done()
	defer s.shardWg.Wait()
	defer s.ticker.Stop()

	for range s.ticker.C {
		select {
		case <-ctx.Done():
			// 级联取消
			s.cleanup()
			return
		default:
			batch := s.pickLocks()
			if len(batch) == 0 {
				continue
			}
			for _, entry := range batch {
				et := entry
				s.shardWg.Add(1)
				err := s.pool.Submit(func() {
					defer s.shardWg.Done()
					ok, err := s.retryer(ctx, et)
					if err != nil || !ok {
						// 记录日志并调用回调函数通知调用方
						s.l.Error("Failed to refresh lock",
							logger.StringField("key", et.key),
							logger.ErrorField(err))
						s.safeCallback(et.cb, et.key, err)
						return
					}

					// 更新锁的下次续约时间，有效期的1/2时间开始续约
					entry.nextRefreshAt = time.Now().UnixMilli() + et.ttl/2
					s.pushQ(entry)
					s.l.Info("Refreshed lock",
						logger.StringField("key", et.key),
						logger.IntField("nextRefreshAt", int(et.nextRefreshAt)))
				})
				if err != nil {
					// 记录日志
					s.l.Error("Failed to submit task to pool", logger.ErrorField(err))
					s.shardWg.Done()
					// 处理失败，需要再重新放回到优先级队列中
					s.pushQ(entry)
				}
			}
		}
	}
}

func (s *Shard) pushQ(entry *MutexEntry) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.q.Push(entry.key, entry.nextRefreshAt)
}

// cleanup 清空当前分片中的优先级队列和映射关系，但是不释放锁
func (s *Shard) cleanup() {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.q = nil
	s.m = nil
	if s.pool != nil {
		s.pool.Release()
	}
	s.l.Info("Cleanup shard", logger.StringField("shardID", s.shardID))
}

// retryer 专门处理分布式锁的续约重试
func (s *Shard) retryer(ctx context.Context, et *MutexEntry) (bool, error) {
	const maxRetries = 5
	const baseDelay = time.Millisecond * 20
	// 指数退避多次重试
	for i := 0; i < maxRetries; i++ {
		timeout := time.Duration(i+1) * time.Second
		lCtx, cancel := context.WithTimeout(context.Background(), timeout)
		ok, err := et.mu.ExtendContext(lCtx)
		cancel()
		if err == nil && ok {
			return true, nil
		}

		if errors.Is(err, redsync.ErrExtendFailed) || errors.Is(err, redsync.ErrExtendFailed) {
			s.handleRefreshFailure(et.key, err, et.cb)
			return false, err
		}

		s.l.Error("Failed to refresh lock",
			logger.StringField("key", et.key),
			logger.ErrorField(err),
			logger.BoolField("ok", ok))

		delay := baseDelay * time.Duration(1<<uint(i))
		select {
		case <-ctx.Done():
			return false, fmt.Errorf("retry later: %w", ctx.Err())
		case <-time.After(delay):
			// 执行下一次重试
			continue
		}
	}

	return false, errors.New("retry exceeded max retries")
}

func (s *Shard) handleRefreshFailure(key string, err error, callback CallBackFunc) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.m, key)
	s.safeCallback(callback, key, err)
}

func (s *Shard) safeCallback(callback CallBackFunc, key string, err error) {
	defer func() {
		if r := recover(); r != nil {
			s.l.Error("Panic in safeCallback",
				logger.StringField("panic", fmt.Sprintf("%v", r)))
		}
	}()

	callback(key, err)
}

func (s *Shard) pickLocks() []*MutexEntry {
	s.mu.Lock()
	defer s.mu.Unlock()
	batchQueue := s.q.BatchPop(batchSize)
	var batch []*MutexEntry
	for _, task := range batchQueue {
		tk := task
		entry, ok := s.m[tk.Key]
		if !ok || entry == nil {
			// 已经被调用方给主动释放掉了
			continue
		}

		// 如果取出来的任务的下次刷新时间距离当前时间已经超过一半有效期了，
		// 不到执行的时候，则重新加入队列
		urgency := float64(entry.nextRefreshAt-time.Now().UnixMilli()) / float64(entry.ttl)
		if urgency > 0.5 {
			s.l.Info("skip refresh", logger.StringField("key", entry.key))
			s.q.Push(entry.key, entry.nextRefreshAt)
		}
		batch = append(batch, entry)
	}
	s.l.Debug("pick data",
		logger.IntField("batchSize", len(batch)))
	return batch
}

type MutexRefreshTask struct {
	// 锁名称
	key string
	// 下次续约的时间
	nextRefreshAt int64
}

type MutexEntry struct {
	// 锁的名称
	key string
	// 持有的锁
	mu *redsync.Mutex
	// 锁的唯一标识
	token string
	// 回调函数
	cb CallBackFunc
	// 申请时间
	acquiredAt int64
	// 有效期
	ttl int64
	// 下次刷新时间
	nextRefreshAt int64
}
