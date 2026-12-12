package engine

import (
	"context"
	"fmt"
	"strings"
	"sync"
)

// 只登记进入正常检查点收尾、且正在等实时出口的挂载。每个挂载同时只等一个槽。
type checkpointSubWaits struct {
	mu    sync.Mutex
	slots map[*slot]*checkpointSubWaitSlot
}

type checkpointSubWaitSlot struct {
	owner   *checkpointSubWait
	waiters int
	// 活跃边均被并入，撤边可留在旧分量中。分量只用于跳过肯定不成环的新边。
	parent *checkpointSubWaitSlot
	rank   int
}

func (s *checkpointSubWaitSlot) root() *checkpointSubWaitSlot {
	for s.parent != nil {
		if s.parent.parent != nil {
			s.parent = s.parent.parent
		}
		s = s.parent
	}
	return s
}

// join 合并两个分量，返回本次是否接通了原先分开的分量。调用方持 w.mu。
func (s *checkpointSubWaitSlot) join(other *checkpointSubWaitSlot) bool {
	a, b := s.root(), other.root()
	if a == b {
		return false
	}
	if a.rank < b.rank {
		a, b = b, a
	}
	b.parent = a
	if a.rank == b.rank {
		a.rank++
	}
	return true
}

type checkpointSubWait struct {
	ctx   context.Context
	path  string
	owned []*slot

	outlet string
	source *slot
	done   <-chan struct{}
}

func (w *checkpointSubWaits) add(wait *checkpointSubWait, rc *RunCtx, ws *writeSet) {
	for source := range ws.unopenedSubSources {
		wait.owned = append(wait.owned, source)
	}
	for _, ref := range rc.node.provides {
		if !isManagedStreamType(ref.typ) {
			continue
		}
		// 恢复已确认失败时，只安装透传绑定。挂载剩下的自有出口仍等本次提交。
		source := rc.exec.slotOf(ref)
		if !source.hasSourceOrArrival() {
			wait.owned = append(wait.owned, source)
		}
	}
	if len(wait.owned) == 0 {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.slots == nil {
		w.slots = make(map[*slot]*checkpointSubWaitSlot)
	}
	first := w.slotOf(wait.owned[0])
	for _, source := range wait.owned {
		s := w.slotOf(source)
		s.owner = wait
		first.join(s)
	}
}

func (w *checkpointSubWaits) slotOf(source *slot) *checkpointSubWaitSlot {
	s := w.slots[source]
	if s == nil {
		s = &checkpointSubWaitSlot{}
		w.slots[source] = s
	}
	return s
}

func (w *checkpointSubWaits) releaseSlot(source *slot, s *checkpointSubWaitSlot) {
	if s.owner == nil && s.waiters == 0 {
		delete(w.slots, source)
	}
}

func (w *checkpointSubWaits) remove(wait *checkpointSubWait) {
	if len(wait.owned) == 0 {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	w.forgetSource(wait)
	for _, source := range wait.owned {
		s := w.slots[source]
		s.owner = nil
		w.releaseSlot(source, s)
	}
}

func (w *checkpointSubWaits) forgetSource(wait *checkpointSubWait) {
	if source := wait.source; source != nil {
		s := w.slots[source]
		s.waiters--
		w.releaseSlot(source, s)
		wait.source = nil
	}
}

func (w *checkpointSubWaits) block(wait *checkpointSubWait, outlet string, source *slot, done <-chan struct{}) error {
	if len(wait.owned) == 0 {
		return nil
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	target := w.slotOf(source)
	if wait.source != source {
		w.forgetSource(wait)
		target.waiters++
		wait.source = source
	}
	wait.outlet, wait.done = outlet, done
	if w.slots[wait.owned[0]].join(target) {
		return nil
	}
	// 旧分量可以包含已经撤掉的边。只有逐条核对仍在等待的真实边才能报环。
	first := wait
	for at := wait; at.source != nil; {
		next := w.slots[at.source].owner
		if next == nil || at.ctx.Err() != nil {
			return nil
		}
		select {
		case <-at.done:
			return nil // 到达或换了绑定，旧等待已解除。
		default:
		}
		if next == wait {
			err := w.cycle(first)
			w.forgetSource(wait) // 撤掉新边，随后用已有可靠首错终止执行。
			return err
		}
		if next.path < first.path {
			first = next
		}
		at = next
	}
	return nil
}

func (w *checkpointSubWaits) cycle(first *checkpointSubWait) error {
	var edges []string
	for at := first; ; {
		next := w.slots[at.source].owner
		edges = append(edges, fmt.Sprintf("Sub %q output %q waits for Sub %q", at.path, at.outlet, next.path))
		if next == first {
			return fmt.Errorf("stream commit cycle (%s)", strings.Join(edges, ", "))
		}
		at = next
	}
}
