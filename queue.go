package locker

import (
	"container/heap"
	"sync"
	"time"
)

// RefreshTask 续约任务
type RefreshTask struct {
	Key           string // 锁的key
	NextRefreshAt int64  // 下次续约时间戳（毫秒）
	index         int    // 在堆中的索引，用于快速更新
	createdAt     int64  // 创建时间，用于监控
}

// RefreshPriorityQueue 基于下次续约时间的优先级队列
type RefreshPriorityQueue struct {
	mu       sync.RWMutex
	heap     refreshHeap
	keyIndex map[string]*RefreshTask // 用于快速查找和删除
}

// refreshHeap 实现 heap.Interface 的内部堆结构
type refreshHeap []*RefreshTask

func (h refreshHeap) Len() int { return len(h) }

func (h refreshHeap) Less(i, j int) bool {
	// 下次续约时间越早，优先级越高
	return h[i].NextRefreshAt < h[j].NextRefreshAt
}

func (h refreshHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].index = i
	h[j].index = j
}

func (h *refreshHeap) Push(x interface{}) {
	n := len(*h)
	item := x.(*RefreshTask)
	item.index = n
	*h = append(*h, item)
}

func (h *refreshHeap) Pop() interface{} {
	old := *h
	n := len(old)
	item := old[n-1]
	old[n-1] = nil // 避免内存泄漏
	item.index = -1
	*h = old[0 : n-1]
	return item
}

// newRefreshPriorityQueue 创建新的优先级队列
func newRefreshPriorityQueue() *RefreshPriorityQueue {
	pq := &RefreshPriorityQueue{
		heap:     make(refreshHeap, 0),
		keyIndex: make(map[string]*RefreshTask),
	}
	heap.Init(&pq.heap)
	return pq
}

// Push 添加或更新任务
func (pq *RefreshPriorityQueue) Push(key string, nextRefreshAt int64) {
	pq.mu.Lock()
	defer pq.mu.Unlock()

	// 如果任务已经存在，更新它
	if existing, exists := pq.keyIndex[key]; exists {
		// 只有新的刷新时间更早时才更新，避免无限推迟
		if nextRefreshAt < existing.NextRefreshAt {
			existing.NextRefreshAt = nextRefreshAt
			heap.Fix(&pq.heap, existing.index)
		}
		return
	}

	// 创建新任务
	task := &RefreshTask{
		Key:           key,
		NextRefreshAt: nextRefreshAt,
		createdAt:     time.Now().UnixMilli(),
	}

	heap.Push(&pq.heap, task)
	pq.keyIndex[key] = task
}

// BatchPop 批量获取到期的任务
func (pq *RefreshPriorityQueue) BatchPop(batchSize int) []*RefreshTask {
	pq.mu.Lock()
	defer pq.mu.Unlock()

	if pq.heap.Len() == 0 {
		return nil
	}

	now := time.Now().UnixMilli()
	var batch []*RefreshTask

	for i := 0; i < batchSize && pq.heap.Len() > 0; i++ {
		// 查看堆顶元素（最早到期的任务）
		earliestTask := pq.heap[0]

		// 如果最早的任务还没到期，停止批量获取
		if earliestTask.NextRefreshAt > now {
			break
		}

		// 任务已经到期，立即处理
		task := heap.Pop(&pq.heap).(*RefreshTask)
		delete(pq.keyIndex, task.Key)
		batch = append(batch, task)
	}

	return batch
}

// Remove 移除指定key的任务
func (pq *RefreshPriorityQueue) Remove(key string) bool {
	pq.mu.Lock()
	defer pq.mu.Unlock()

	task, exists := pq.keyIndex[key]
	if !exists {
		return false
	}

	// 从堆中移除
	heap.Remove(&pq.heap, task.index)
	delete(pq.keyIndex, key)
	return true
}

// Peek 查看最早到期的任务（不移除）
func (pq *RefreshPriorityQueue) Peek() (*RefreshTask, bool) {
	pq.mu.RLock()
	defer pq.mu.RUnlock()

	if pq.heap.Len() == 0 {
		return nil, false
	}
	return pq.heap[0], true
}

// Len 返回队列长度
func (pq *RefreshPriorityQueue) Len() int {
	pq.mu.RLock()
	defer pq.mu.RUnlock()
	return pq.heap.Len()
}

// Contains 检查key是否存在
func (pq *RefreshPriorityQueue) Contains(key string) bool {
	pq.mu.RLock()
	defer pq.mu.RUnlock()
	_, exists := pq.keyIndex[key]
	return exists
}

// GetNextRefreshTime 获取下一个任务的刷新时间
func (pq *RefreshPriorityQueue) GetNextRefreshTime() (int64, bool) {
	if task, exists := pq.Peek(); exists {
		return task.NextRefreshAt, true
	}
	return 0, false
}

// Clear 清空队列
func (pq *RefreshPriorityQueue) Clear() {
	pq.mu.Lock()
	defer pq.mu.Unlock()

	pq.heap = make(refreshHeap, 0)
	pq.keyIndex = make(map[string]*RefreshTask)
}
