package observe

import (
	"sync"
	"testing"
)

type fanoutSinkFunc func(Record)

func (f fanoutSinkFunc) Write(r Record) { f(r) }

func TestMultiSinkContinuesAfterMemberPanic(t *testing.T) {
	var order []int
	multi := MultiSink{
		fanoutSinkFunc(func(Record) { order = append(order, 1); panic("write failed") }),
		nil,
		fanoutSinkFunc(func(Record) { order = append(order, 2) }),
		fanoutSinkFunc(func(Record) { order = append(order, 3); panic(nil) }),
		fanoutSinkFunc(func(r Record) {
			order = append(order, 4)
			if r.Event != "workflow.finished" {
				t.Errorf("event = %q", r.Event)
			}
		}),
	}
	multi.Write(Record{Event: "workflow.finished"})
	if len(order) != 4 || order[0] != 1 || order[1] != 2 || order[2] != 3 || order[3] != 4 {
		t.Fatalf("write order = %v, want [1 2 3 4]", order)
	}
}

// MultiSink 把同一个带 Attrs 的 Record 扇出给多个 Sink，多 goroutine
// 并发 Write + 并发 Snapshot：验证引用语义契约（产出方 Write 后不再
// 修改、Sink 只读消费）在 -race 下无竞争（#125 审核修订 3 的验收锚）。
func TestMultiSinkConcurrentAttrsFanout(t *testing.T) {
	const sinks, writers = 4, 8
	var sinksList []Sink
	mems := make([]*MemorySink, sinks)
	for i := range mems {
		mems[i] = &MemorySink{}
		sinksList = append(sinksList, mems[i])
	}
	multi := MultiSink(sinksList)

	rec := Record{HostID: "h", TraceID: "tr-fanout", Source: SourceObserver, Event: "app.after_response"}
	Set(&rec.Attrs, "app.model", "m1")
	Set(&rec.Attrs, "app.tokens_in", int64(10))

	var wg sync.WaitGroup
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			// 同一条 Record（同一 Attrs 条目切片）被并发扇出：只读竞争。
			for i := 0; i < 25; i++ {
				multi.Write(rec)
			}
		}()
	}
	// 并发读者与写入者同时跑：模拟 Sink 侧的异步消费视角。
	stop := make(chan struct{})
	readerDone := make(chan struct{})
	go func() {
		defer close(readerDone)
		for {
			select {
			case <-stop:
				return
			default:
				for _, m := range mems {
					for _, r := range m.Snapshot() {
						_, _ = Get[string](r.Attrs, "app.model")
					}
				}
			}
		}
	}()

	wg.Wait()
	close(stop)
	<-readerDone

	for _, m := range mems {
		if got := m.Len(); got != writers*25 {
			t.Fatalf("sink collected %d records, want %d", got, writers*25)
		}
	}
}
