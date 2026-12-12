package engine

import (
	"fmt"
	"reflect"
)

// checkCheckpointStartLocked 检查本次配置及根执行的整树声明，调用方持图锁。
func (e *Execution) checkCheckpointStartLocked() error {
	c := e.checkpoint
	if c.scope == "" || c.hooks.OpenAttempt == nil || c.hooks.FailAttempt == nil || c.hooks.OpenChild == nil || c.hooks.Commit == nil {
		return fmt.Errorf("pulse: checkpoint mode requires a scope and all four hooks")
	}
	if c.hooks.StreamHooks != nil && !c.hooks.StreamHooks.complete() {
		return fmt.Errorf("pulse: checkpoint StreamHooks requires all six hooks")
	}
	// 子执行继承已校验的钩子，根执行已经校验并封闭了整棵定义树。
	if e.mounted {
		return nil
	}
	return e.graph.checkCheckpointDeclarationsLocked(c, make(map[*Graph]bool))
}

// 同一次根检查中，同一图定义在多个挂载点的静态类型相同。
func (g *Graph) checkCheckpointDeclarationsLocked(c *checkpointConfig, seen map[*Graph]bool) error {
	seen[g] = true
	for _, ref := range g.inPortOrder {
		if err := checkCheckpointDeclaration(c, ref); err != nil {
			return err
		}
	}
	for _, ref := range g.outPortOrder {
		if err := checkCheckpointDeclaration(c, ref); err != nil {
			return err
		}
	}
	for _, n := range g.nodes {
		for _, ref := range n.requires {
			if err := checkCheckpointDeclaration(c, ref); err != nil {
				return fmt.Errorf("pulse: checkpoint node %q: %w", n.id, err)
			}
		}
		for _, ref := range n.provides {
			if err := checkCheckpointDeclaration(c, ref); err != nil {
				return fmt.Errorf("pulse: checkpoint node %q: %w", n.id, err)
			}
		}
		if n.child != nil && !seen[n.child] {
			err := func() error {
				n.child.mu.Lock()
				defer n.child.mu.Unlock()
				return n.child.checkCheckpointDeclarationsLocked(c, seen)
			}()
			if err != nil {
				return err
			}
		}
	}
	return nil
}

// checkCheckpointInputsLocked 检查本次已经收到的动态值；接口键里也不能藏 channel。
// 调用方持 Graph.mu；槽位只读，不调用 Codec 或宿主代码。
func (e *Execution) checkCheckpointInputsLocked() error {
	for _, ref := range e.graph.inPortOrder {
		if _, supplied := e.seeded[ref.name]; !supplied {
			continue
		}
		e.slotsMu.Lock()
		s := e.slots[ref.name]
		e.slotsMu.Unlock()
		st, value := s.snapshot()
		if st == slotPending { // 有效 In 绑定尚未到达，不是一个待保存的成果。
			continue
		}
		if err := checkCheckpointOutput(checkpointOutput(ref, st, value)); err != nil {
			return fmt.Errorf("pulse: checkpoint input: %w", err)
		}
	}
	return nil
}

// applyRestoreLocked 在全量验证以后灌入；输入不能占输出，且每条输出只有一个节点来源。
// 调用方持装配锁、Graph.mu 和 Execution.mu，还未发任何事件或提交 goroutine。
func (e *Execution) applyRestoreLocked() error {
	// 本作用域已整批预检；跨作用域缓存也须先整批核验，失败不能安装任何槽位
	// 或改变已有端点。树锁保护缓存和 Open 结果安装，不在这里调用可靠钩子。
	f := e.checkpoint.failure
	f.mu.Lock()
	defer f.mu.Unlock()
	descriptors := make(map[CheckpointStreamID]CheckpointStreamDescriptor)
	var order []CheckpointStreamID
	for _, r := range e.restore {
		for _, o := range r.Outputs {
			if o.Stream != nil {
				descriptor := *o.Stream
				logical := checkpointStreamLogicalID(descriptor.ID)
				if previous, exists := descriptors[logical]; exists {
					descriptor, _ = mergeCheckpointStreamReference(previous, descriptor)
				} else {
					order = append(order, logical)
				}
				descriptors[logical] = descriptor
			}
		}
	}
	for _, logical := range order {
		if cached := f.streams[logical]; cached != nil {
			descriptor := descriptors[logical]
			if cached.opened {
				if err := checkCheckpointStreamReference(*cached.endpoint.pulseCheckpointDescriptor(), descriptor, cached.resumed); err != nil {
					return err
				}
			} else if cached.hasReference {
				var err error
				descriptors[logical], err = mergeCheckpointStreamConstraints(cached.reference, descriptor)
				if err != nil {
					return err
				}
			} else if !sameCheckpointStreamSource(*cached.endpoint.pulseCheckpointDescriptor(), descriptor) {
				return fmt.Errorf("checkpoint stream %q reference names a different pending source", descriptor.ID.Key)
			}
		}
	}
	if len(order) != 0 && f.streams == nil {
		f.streams = make(map[CheckpointStreamID]*checkpointStreamCache)
	}
	for _, logical := range order {
		if cached := f.streams[logical]; cached == nil {
			f.streams[logical] = &checkpointStreamCache{reference: descriptors[logical], hasReference: true}
		} else if !cached.opened {
			cached.reference, cached.hasReference = descriptors[logical], true
		}
	}
	e.restored = make(map[*Node]NodeCheckpoint, len(e.restore))
	nodes := make(map[string]*Node, len(e.graph.nodes))
	for _, n := range e.graph.nodes {
		nodes[n.id] = n
	}
	for _, r := range e.restore {
		e.restored[nodes[r.NodeID]] = r
		for _, o := range r.Outputs {
			s := e.slotOf(keyRef{name: o.Key.Name, typ: o.Key.Type})
			if o.State == SlotStateSkipped {
				_ = s.resolveSkip()
			} else if o.Stream != nil {
				cached := f.streams[checkpointStreamLogicalID(o.Stream.ID)]
				if cached.endpoint == nil {
					factory := reflect.Zero(o.Key.Type).Interface().(checkpointStreamFactory)
					cached.endpoint = factory.pulseRestoreCheckpoint(e, descriptors[checkpointStreamLogicalID(o.Stream.ID)], cached).(checkpointEndpoint)
				}
				_ = s.resolveValue(cached.endpoint)
			} else {
				// 全量预检已确认可赋值；安装仍须落成键的声明类型。
				value, _ := valueForType(reflect.ValueOf(o.Value), o.Key.Type)
				_ = s.resolveValue(value.Interface())
			}
		}
	}
	return nil
}

// 类型检查管声明，实际值检查穿透 interface。沿引用记身份，避免自指 map/slice/指针无限递归。
// 不调用 Interface、用户方法或 Codec，也不复制业务对象；与 Set 的值一样，遍历期间不能并发改值。
type checkpointValueVisit struct {
	typ    reflect.Type
	ptr    uintptr
	length int
}

func checkpointChannelValue(v reflect.Value, seen map[checkpointValueVisit]bool) bool {
	if !v.IsValid() {
		return false
	}
	if v.Kind() == reflect.Chan || isManagedStreamType(v.Type()) {
		return true
	}
	if v.Kind() == reflect.Interface {
		return !v.IsNil() && checkpointChannelValue(v.Elem(), seen)
	}
	var visit checkpointValueVisit
	switch v.Kind() {
	case reflect.Pointer, reflect.Slice, reflect.Map:
		if v.IsNil() {
			return false
		}
		visit.typ = v.Type()
		if v.Kind() == reflect.Map {
			visit.ptr = uintptr(v.UnsafePointer())
		} else {
			visit.ptr = v.Pointer()
		}
		if v.Kind() == reflect.Slice {
			visit.length = v.Len() // 同一底层数组的不同长度视图不能互相遮住后半段。
		}
		if seen[visit] {
			return false
		}
		if seen == nil {
			seen = make(map[checkpointValueVisit]bool)
		}
		seen[visit] = true
	}
	switch v.Kind() {
	case reflect.Pointer:
		return checkpointChannelValue(v.Elem(), seen)
	case reflect.Slice, reflect.Array:
		for i := 0; i < v.Len(); i++ {
			if checkpointChannelValue(v.Index(i), seen) {
				return true
			}
		}
	case reflect.Map:
		iter := v.MapRange()
		for iter.Next() {
			if checkpointChannelValue(iter.Key(), seen) || checkpointChannelValue(iter.Value(), seen) {
				return true
			}
		}
	case reflect.Struct:
		for i := 0; i < v.NumField(); i++ {
			if checkpointChannelValue(v.Field(i), seen) {
				return true
			}
		}
	}
	return false
}

// 已确认键归完整节点帧，不归消息尝试；连续消息和恢复都不能重复保存普通键。
// 共用执行树锁只保护索引，不在锁内调用钩子或读取业务值。
func (rc *RunCtx) checkpointValueConfirmed(name string) bool {
	failure := rc.exec.checkpoint.failure
	failure.mu.Lock()
	defer failure.mu.Unlock()
	return failure.values[rc.checkpointWrites][name]
}

func (rc *RunCtx) confirmCheckpointValues(values []CheckpointOutput) {
	if len(values) == 0 {
		return
	}
	failure := rc.exec.checkpoint.failure
	failure.mu.Lock()
	defer failure.mu.Unlock()
	if failure.values == nil {
		failure.values = make(map[*writeSet]map[string]bool)
	}
	confirmed := failure.values[rc.checkpointWrites]
	if confirmed == nil {
		confirmed = make(map[string]bool, len(values))
		failure.values[rc.checkpointWrites] = confirmed
	}
	for _, value := range values {
		confirmed[value.Key.Name] = true
	}
}

func (rc *RunCtx) forgetCheckpointValues() {
	failure := rc.exec.checkpoint.failure
	failure.mu.Lock()
	defer failure.mu.Unlock()
	delete(failure.values, rc.checkpointWrites)
}

// 全量验证后才安装恢复子集；不能让存储钩子借它发布别人的键、流或未到达值。
func checkCheckpointAttemptValues(n *Node, values []CheckpointOutput) error {
	keys := make(map[string]keyRef, len(n.provides))
	for _, ref := range n.provides {
		keys[ref.name] = ref
	}
	for _, output := range values {
		ref, ok := keys[output.Key.Name]
		if !ok || output.Key != checkpointKey(ref) || isLiveStreamType(ref.typ) || output.Stream != nil {
			return fmt.Errorf("checkpoint node %q: undeclared, duplicate or non-ordinary message value %q", n.id, output.Key.Name)
		}
		delete(keys, output.Key.Name)
		if err := checkCheckpointOutput(output); err != nil {
			return err
		}
	}
	return nil
}
