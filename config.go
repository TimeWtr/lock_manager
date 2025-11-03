package locker

import "time"

type ManagerConfig struct {
	// 锁的前缀
	Prefix string
	// 管理器节点标识
	NodeID string
	// 分片的数量
	ShardCount int
	// 每一个分片下的Worker数量，这个Worker是处理同一批
	// 的锁的续约的功能，这里定义的是最多有几个
	ShardWorkers int
	// 每一个分片下的优先级队列的长度，每一个分片有一个
	QueueSize int
	// 每一个分片批次续约的锁数量
	BatchSize int
	// 单节点的最大锁数量
	MaxLocks int
	// 批次续约的时间间隔，比如每一轮次续约需要间隔(休眠)100毫秒
	RefreshInterval time.Duration
}
