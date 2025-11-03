package locker

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestManagerConfig(t *testing.T) {
	cfg := &ManagerConfig{
		Prefix:          "test",
		NodeID:          "node1",
		ShardCount:      10,
		ShardWorkers:    5,
		QueueSize:       1000,
		BatchSize:       50,
		MaxLocks:        10000,
		RefreshInterval: time.Millisecond * 100,
	}

	assert.Equal(t, "test", cfg.Prefix)
	assert.Equal(t, "node1", cfg.NodeID)
	assert.Equal(t, 10, cfg.ShardCount)
	assert.Equal(t, 5, cfg.ShardWorkers)
	assert.Equal(t, 1000, cfg.QueueSize)
	assert.Equal(t, 50, cfg.BatchSize)
	assert.Equal(t, 10000, cfg.MaxLocks)
	assert.Equal(t, time.Millisecond*100, cfg.RefreshInterval)
}
