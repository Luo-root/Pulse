package engine

import (
	"cmp"
	"reflect"
	"slices"
	"sync"
)

// streamLock 把同一端点的状态锁和操作门配对。别名共享这两个对象。
type streamLock struct {
	state     *sync.Mutex
	operation *streamOperation
	address   uintptr
}

func (s *managedStream[T]) streamLock() streamLock {
	return streamLock{state: &s.mu, operation: &s.operation}
}

type streamLocks []streamLock

// ordered 按状态锁地址排序并合并别名。操作门与状态锁依此顺序获取，
// 地址只在本次提交中比较，指针随集合保留到释放。
func (locks streamLocks) ordered() streamLocks {
	for i := range locks {
		locks[i].address = reflect.ValueOf(locks[i].state).Pointer()
	}
	slices.SortFunc(locks, func(a, b streamLock) int { return cmp.Compare(a.address, b.address) })
	return slices.CompactFunc(locks, func(a, b streamLock) bool { return a.state == b.state })
}

func (locks streamLocks) lockOperations(rc *RunCtx) error {
	for i, lock := range locks {
		if err := lock.operation.lock(rc); err != nil {
			locks[:i].unlockOperations()
			return err
		}
	}
	return nil
}

func (locks streamLocks) unlockOperations() {
	for i := len(locks) - 1; i >= 0; i-- {
		locks[i].operation.unlock()
	}
}

func (locks streamLocks) lockStates() {
	for _, lock := range locks {
		lock.state.Lock()
	}
}

func (locks streamLocks) unlockStates() {
	for i := len(locks) - 1; i >= 0; i-- {
		locks[i].state.Unlock()
	}
}
