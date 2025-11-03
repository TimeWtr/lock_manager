package locker

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestRefreshPriorityQueue_BasicOperations(t *testing.T) {
	pq := newRefreshPriorityQueue()

	// Test empty queue
	assert.Equal(t, 0, pq.Len())
	_, exists := pq.Peek()
	assert.False(t, exists)

	// Test Push
	now := time.Now().UnixMilli()
	pq.Push("key1", now+1000)
	pq.Push("key2", now+500)
	pq.Push("key3", now+1500)

	assert.Equal(t, 3, pq.Len())
	assert.True(t, pq.Contains("key1"))
	assert.True(t, pq.Contains("key2"))
	assert.True(t, pq.Contains("key3"))

	// Test Peek - should return the earliest task
	task, exists := pq.Peek()
	assert.True(t, exists)
	assert.Equal(t, "key2", task.Key) // key2 has earliest refresh time
}

func TestRefreshPriorityQueue_PriorityOrder(t *testing.T) {
	pq := newRefreshPriorityQueue()

	now := time.Now().UnixMilli()

	// Push tasks in random order
	pq.Push("key3", now+300)
	pq.Push("key1", now+100)
	pq.Push("key4", now+400)
	pq.Push("key2", now+200)

	// Tasks should be returned in order of NextRefreshAt
	expectedOrder := []string{"key1", "key2", "key3", "key4"}

	for _, expectedKey := range expectedOrder {
		task, exists := pq.Peek()
		assert.True(t, exists)
		assert.Equal(t, expectedKey, task.Key)

		// Remove the task we just checked
		pq.Remove(expectedKey)
	}

	assert.Equal(t, 0, pq.Len())
}

func TestRefreshPriorityQueue_UpdateExisting(t *testing.T) {
	pq := newRefreshPriorityQueue()

	now := time.Now().UnixMilli()

	// Push initial task
	pq.Push("key1", now+1000)
	pq.Push("key2", now+500)

	// Update key1 with earlier time
	pq.Push("key1", now+300)

	// Now key1 should be the earliest
	task, exists := pq.Peek()
	assert.True(t, exists)
	assert.Equal(t, "key1", task.Key)
	assert.Equal(t, now+300, task.NextRefreshAt)

	// Update key1 with later time (should be ignored)
	pq.Push("key1", now+2000)
	task, exists = pq.Peek()
	assert.True(t, exists)
	assert.Equal(t, "key1", task.Key)            // Should still be key1 because we don't update to later time
	assert.Equal(t, now+300, task.NextRefreshAt) // Time should not change
}

func TestRefreshPriorityQueue_BatchPop(t *testing.T) {
	pq := newRefreshPriorityQueue()

	now := time.Now().UnixMilli()

	// Add some expired tasks and some future tasks
	pq.Push("key1", now-1000) // expired
	pq.Push("key2", now-500)  // expired
	pq.Push("key3", now+1000) // future
	pq.Push("key4", now-200)  // expired
	pq.Push("key5", now+2000) // future

	// Batch pop with size 5, should only get expired tasks
	batch := pq.BatchPop(5)
	assert.Equal(t, 3, len(batch)) // Only 3 expired tasks

	// Verify we got the expired tasks in correct order
	expectedOrder := []string{"key1", "key2", "key4"} // Sorted by NextRefreshAt
	for i, task := range batch {
		assert.Equal(t, expectedOrder[i], task.Key)
		assert.True(t, task.NextRefreshAt <= now)
	}

	// Queue should now contain only future tasks
	assert.Equal(t, 2, pq.Len())
	task, exists := pq.Peek()
	assert.True(t, exists)
	assert.Equal(t, "key3", task.Key)
}

func TestRefreshPriorityQueue_BatchPopPartial(t *testing.T) {
	pq := newRefreshPriorityQueue()

	now := time.Now().UnixMilli()

	// Add multiple expired tasks
	for i := 0; i < 10; i++ {
		pq.Push(string(rune('a'+i)), now-int64(i*100))
	}

	// Batch pop with smaller size
	batch := pq.BatchPop(5)
	assert.Equal(t, 5, len(batch))

	// Should get the 5 most expired tasks
	expectedKeys := []string{"j", "i", "h", "g", "f"} // Sorted by NextRefreshAt (ascending)
	for i, task := range batch {
		assert.Equal(t, expectedKeys[i], task.Key)
	}

	// Queue should have remaining tasks
	assert.Equal(t, 5, pq.Len())
}

func TestRefreshPriorityQueue_Remove(t *testing.T) {
	pq := newRefreshPriorityQueue()

	now := time.Now().UnixMilli()

	pq.Push("key1", now+100)
	pq.Push("key2", now+200)
	pq.Push("key3", now+300)

	// Remove middle task
	removed := pq.Remove("key2")
	assert.True(t, removed)
	assert.Equal(t, 2, pq.Len())
	assert.False(t, pq.Contains("key2"))

	// Peek should still return key1 (earliest)
	task, exists := pq.Peek()
	assert.True(t, exists)
	assert.Equal(t, "key1", task.Key)

	// Remove non-existent key
	removed = pq.Remove("nonexistent")
	assert.False(t, removed)
	assert.Equal(t, 2, pq.Len())
}

func TestRefreshPriorityQueue_ConcurrentAccess(t *testing.T) {
	pq := newRefreshPriorityQueue()
	done := make(chan bool, 3)

	// Concurrent pushes
	go func() {
		for i := 0; i < 100; i++ {
			pq.Push(string(rune('a'+i)), time.Now().UnixMilli()+int64(i))
		}
		done <- true
	}()

	// Concurrent peeks and length checks
	go func() {
		for i := 0; i < 100; i++ {
			pq.Len()
			pq.Peek()
			time.Sleep(time.Microsecond)
		}
		done <- true
	}()

	// Concurrent removes
	go func() {
		for i := 0; i < 50; i++ {
			pq.Remove(string(rune('a' + i)))
			time.Sleep(time.Microsecond)
		}
		done <- true
	}()

	// Wait for all goroutines to complete
	for i := 0; i < 3; i++ {
		<-done
	}

	// Queue should still be in consistent state
	assert.True(t, pq.Len() > 0)

	// Verify heap property is maintained
	pq.mu.RLock()
	defer pq.mu.RUnlock()

	for i := 0; i < pq.heap.Len(); i++ {
		left := 2*i + 1
		right := 2*i + 2

		if left < pq.heap.Len() {
			assert.True(t, pq.heap[i].NextRefreshAt <= pq.heap[left].NextRefreshAt,
				"Heap property violated at index %d", i)
		}
		if right < pq.heap.Len() {
			assert.True(t, pq.heap[i].NextRefreshAt <= pq.heap[right].NextRefreshAt,
				"Heap property violated at index %d", i)
		}
	}
}

func TestRefreshPriorityQueue_EdgeCases(t *testing.T) {
	pq := newRefreshPriorityQueue()

	// Test BatchPop on empty queue
	batch := pq.BatchPop(10)
	assert.Nil(t, batch)

	// Test Remove on empty queue
	removed := pq.Remove("nonexistent")
	assert.False(t, removed)

	// Test Push with duplicate keys and verify update logic
	now := time.Now().UnixMilli()
	pq.Push("key1", now+1000)
	pq.Push("key1", now+500)  // Should update to earlier time
	pq.Push("key1", now+1500) // Should be ignored (later time)

	task, exists := pq.Peek()
	assert.True(t, exists)
	assert.Equal(t, "key1", task.Key)
	assert.Equal(t, now+500, task.NextRefreshAt)

	// Test Clear
	pq.Clear()
	assert.Equal(t, 0, pq.Len())
	_, exists = pq.Peek()
	assert.False(t, exists)
}

func TestRefreshPriorityQueue_GetNextRefreshTime(t *testing.T) {
	pq := newRefreshPriorityQueue()

	// Test empty queue
	nextTime, exists := pq.GetNextRefreshTime()
	assert.False(t, exists)
	assert.Equal(t, int64(0), nextTime)

	// Test with tasks
	now := time.Now().UnixMilli()
	expectedTime := now + 500
	pq.Push("key1", expectedTime)

	nextTime, exists = pq.GetNextRefreshTime()
	assert.True(t, exists)
	assert.Equal(t, expectedTime, nextTime)
}

// Benchmark tests
func BenchmarkRefreshPriorityQueue_Push(b *testing.B) {
	pq := newRefreshPriorityQueue()
	now := time.Now().UnixMilli()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		pq.Push(string(rune('a'+(i%26))), now+int64(i))
	}
}

func BenchmarkRefreshPriorityQueue_BatchPop(b *testing.B) {
	pq := newRefreshPriorityQueue()
	now := time.Now().UnixMilli()

	// Pre-populate queue
	for i := 0; i < 10000; i++ {
		pq.Push(string(rune('a'+(i%26))), now-int64(i)) // All expired
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		batch := pq.BatchPop(100)
		if len(batch) > 0 {
			// Re-add some tasks to keep queue populated
			for _, task := range batch[:min(10, len(batch))] {
				pq.Push(task.Key, now+1000)
			}
		}
	}
}

func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}
