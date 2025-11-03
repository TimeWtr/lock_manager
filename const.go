package locker

import "time"

// LockType 锁的类型
type LockType string

const (
	LockTypeExclusive LockType = "exclusive"
	LockTypeShared    LockType = "shared"
)

func (l LockType) String() string {
	return string(l)
}

// CallBackFunc 锁的回调函数，包含处理结果
type CallBackFunc func(key string, err error)

// Priority 锁的优先级，分为极危、高危、中危、低危，根据锁的剩余时间来评级
type Priority int

const (
	PriorityCritical Priority = iota + 1
	PriorityHigh
	PriorityMedium
	PriorityLow
)

func (p Priority) String() string {
	switch p {
	case PriorityCritical:
		return "critical"
	case PriorityHigh:
		return "high"
	case PriorityMedium:
		return "medium"
	case PriorityLow:
		return "low"
	default:
		return "unknown"
	}
}

const (
	maxShardCount          = 50
	maxQueueSize           = 10000
	batchSize              = 100
	defaultShardWorkers    = 5
	defaultRefreshInterval = time.Millisecond * 10
)

type ManagerStatus bool

const (
	ManagerStatusRunning ManagerStatus = true
	ManagerStatusStopped ManagerStatus = false
)

func (ms ManagerStatus) Bool() bool {
	return bool(ms)
}

func (ms ManagerStatus) String() string {
	switch ms {
	case ManagerStatusRunning:
		return "running"
	case ManagerStatusStopped:
		return "stopped"
	default:
		return "unknown"
	}
}
