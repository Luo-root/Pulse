package pulse_test

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/Luo-root/pulse"
	flow "github.com/Luo-root/pulse/core/flow"
)

// 节点正常返回与整轮取消分别判断；这也是中英文取消指南的可执行依据。
func TestCompletedBodyRetainsHostCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	g, err := pulse.New("completed-body-canceled-run", "业务体退出与整轮终态")
	if err != nil {
		t.Fatal(err)
	}
	if err := g.Add(pulse.NewNode("work", "取消宿主后正常返回", nil, nil, func(*pulse.RunCtx) error {
		cancel()
		return nil
	})); err != nil {
		t.Fatal(err)
	}
	e, err := g.NewExecution(ctx, pulse.Inputs{})
	if err != nil {
		t.Fatal(err)
	}
	if err := e.Start(); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := e.Wait(); !errors.Is(err, context.Canceled) {
			t.Fatalf("Wait = %v, want host cancellation", err)
		}
	}
	state := e.Snapshot()
	if state.Nodes[0].Status != flow.NodeStatusCompleted || state.Nodes[0].Err != nil {
		t.Fatalf("body returned nil: node = %+v", state.Nodes[0])
	}
	if state.Graph.Status != flow.GraphStatusCanceled || !errors.Is(state.Graph.Err, context.Canceled) {
		t.Fatalf("run canceled before finalization: graph = %+v", state.Graph)
	}
}

func TestRetryChecksCancellationAfterBackoff(t *testing.T) {
	firstFailure := errors.New("first attempt failed")
	for _, tc := range []struct {
		name     string
		cancelAt flow.AspectPhase
		wantErr  error
		wantRuns int
	}{
		{name: "退避完成后正常重试", wantRuns: 2},
		{name: "退避完成回调中取消", cancelAt: flow.AspectBackoffFinished, wantErr: context.Canceled, wantRuns: 1},
		{name: "确认失败后取消保留原错误", cancelAt: flow.AspectAttemptFinished, wantErr: firstFailure, wantRuns: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			g, err := pulse.New("retry-backoff-cancellation", "退避后的下一次尝试")
			if err != nil {
				t.Fatal(err)
			}
			innerCalls, bodyCalls := 0, 0
			inner := func(rc *pulse.RunCtx, next func(*pulse.RunCtx) error) error {
				innerCalls++
				return next(rc)
			}
			if err := g.Add(pulse.NewNode("work", "首次执行失败", nil, nil, func(*pulse.RunCtx) error {
				bodyCalls++
				if bodyCalls == 1 {
					return firstFailure
				}
				return nil
			}, pulse.Retry(2, time.Millisecond), inner)); err != nil {
				t.Fatal(err)
			}
			var attempts []int
			var retries []int
			observer := flow.ObserverFunc{Aspect: func(e flow.AspectEvent) {
				switch e.Phase {
				case flow.AspectAttemptStarted:
					attempts = append(attempts, e.Attempt)
				case flow.AspectRetrying:
					retries = append(retries, e.Attempt)
				}
				// 退避完成事件同步发送，回调返回前取消，无须用睡眠猜测时序。
				if e.Phase == tc.cancelAt {
					cancel()
				}
			}}
			if err := g.Run(ctx, pulse.Inputs{}, flow.WithExecObserver(observer)); !errors.Is(err, tc.wantErr) {
				t.Errorf("Run = %v, want %v", err, tc.wantErr)
			}
			if innerCalls != tc.wantRuns || bodyCalls != tc.wantRuns {
				t.Errorf("inner aspect calls = %d, body calls = %d, want %d each", innerCalls, bodyCalls, tc.wantRuns)
			}
			wantAttempts := []int{1, 2}[:tc.wantRuns]
			if !slices.Equal(attempts, wantAttempts) || !slices.Equal(retries, wantAttempts[1:]) {
				t.Errorf("attempt_started = %v, retry = %v, want %v and %v", attempts, retries, wantAttempts, wantAttempts[1:])
			}
		})
	}
}
