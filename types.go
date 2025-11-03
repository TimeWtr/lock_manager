package locker

import (
	"context"
	"time"
)

type Locker interface {
	// Acquire 申请分布式锁
	Acquire(ctx context.Context, resource string, expiration time.Duration, callback CallBackFunc) (Lock, error)
	// Release 释放分布式锁
	Release(ctx context.Context, key, token string) error
	// Stop 停止分布式锁管理器
	Stop()
}

type Lock struct {
	Key   string
	Token string
}
