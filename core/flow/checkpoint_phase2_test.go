package pulse

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	coreerrors "github.com/Luo-root/pulse/core/errors"
)

func TestCheckpointTimeoutCancelsAdmittedSharedOpen(t *testing.T) {
	for _, resultMode := range []string{"not-started", "context-error", "wrapped-context", "wrapped-marker", "success"} {
		for _, leaseMode := range []string{"waiter-releases-late", "no-extra-waiter"} {
			t.Run(resultMode+"/"+leaseMode, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					ctx := context.Background()
					graph := mustNew(t, ctx, "timeout-open")
					key := NewKey[Stream[int]]("output")
					declareOut(t, graph, NewPort(key))
					mustAdd(t, graph, NewNode("reader", "", Requires(key), nil, func(*RunCtx) error { return nil }))
					mustAdd(t, graph, NewNode("source", "", nil, Provides(key), func(rc *RunCtx) error {
						_, err := OpenStream(rc, key, WithStreamSource("finite", false))
						return err
					}, Timeout(time.Second)))
					entered := make(chan struct{})
					canceled := make(chan struct{})
					release := make(chan struct{})
					released := false
					defer func() {
						if !released {
							close(release)
						}
					}()
					hooks := checkpointStreamTestHooks(&checkpointProbe{})
					originalOpen := hooks.StreamHooks.Open
					hooks.StreamHooks.Open = func(openCtx context.Context, request CheckpointStreamOpen) (CheckpointStreamRecord, error) {
						close(entered)
						<-openCtx.Done()
						close(canceled)
						<-release
						switch resultMode {
						case "not-started":
							return CheckpointStreamRecord{}, &coreerrors.CheckpointNotStarted{}
						case "context-error":
							return CheckpointStreamRecord{}, context.Canceled
						case "wrapped-context":
							return CheckpointStreamRecord{}, fmt.Errorf("wrapped: %w", context.Canceled)
						case "wrapped-marker":
							return CheckpointStreamRecord{}, fmt.Errorf("wrapped: %w", &coreerrors.CheckpointNotStarted{})
						default:
							return originalOpen(context.Background(), request)
						}
					}
					finished := make(chan error, 2)
					observer := ObserverFunc{GraphFinished: func(_ Site, _ NodeFinishReason, err error) {
						finished <- err
					}}
					execution, err := graph.NewExecution(ctx, Inputs{}, WithExecCheckpoint("root", hooks), WithExecObserver(observer))
					messageTestOK(t, err)
					defer execution.Cancel()
					messageTestOK(t, execution.Start())
					<-entered
					logicalID := checkpointStreamLogicalID(CheckpointStreamID{Scope: "root", NodeID: "source", Key: key.Name(), Group: "default"})
					execution.checkpoint.failure.mu.Lock()
					cached := execution.checkpoint.failure.streams[logicalID]
					execution.checkpoint.failure.mu.Unlock()
					if cached == nil {
						t.Fatal("shared Open did not register its endpoint")
					}
					endpoint, ok := cached.endpoint.(Stream[int])
					if !ok {
						t.Fatalf("cached endpoint has type %T", cached.endpoint)
					}
					var attempt *checkpointStreamAttempt
					if leaseMode == "waiter-releases-late" {
						var start bool
						attempt, start, err = endpoint.state.checkpoint.joinOpen(execution, nil)
						if err != nil || start {
							t.Fatalf("late lease join=%t err=%v", start, err)
						}
					}
					waits := make(chan error, 2)
					go func() { waits <- execution.Wait() }()
					go func() { waits <- execution.Wait() }()
					time.Sleep(time.Second)
					synctest.Wait()
					if leaseMode == "waiter-releases-late" {
						select {
						case <-canceled:
							t.Fatal("Open canceled while a valid waiter remained")
						default:
						}
					}
					if execution.controlCtx.Err() != nil {
						t.Fatal("targeted cancellation canceled root reliable control")
					}
					if leaseMode == "waiter-releases-late" {
						endpoint.state.checkpoint.releaseOpen(execution, attempt, context.Canceled)
						synctest.Wait()
					}
					select {
					case <-canceled:
					default:
						t.Fatal("admitted Open did not receive targeted cancellation after final lease")
					}
					select {
					case err := <-waits:
						t.Fatalf("Wait returned before Hook response: %v", err)
					default:
					}
					close(release)
					released = true
					first, second := <-waits, <-waits
					if first != second {
						t.Fatalf("concurrent Wait results differ: %v / %v", first, second)
					}
					if resultMode == "not-started" || resultMode == "success" {
						if first == nil || !strings.Contains(first.Error(), "timeout after 1s") {
							t.Fatalf("Wait=%v, want node timeout", first)
						}
						if execution.checkpointErr() != nil {
							t.Fatalf("unexpected checkpoint failure: %v", execution.checkpointErr())
						}
					} else {
						var checkpointFailure *coreerrors.CheckpointError
						if !errors.As(first, &checkpointFailure) {
							t.Fatalf("Wait=%v, want CheckpointError", first)
						}
						if resultMode == "context-error" || resultMode == "wrapped-context" {
							if !errors.Is(first, context.Canceled) {
								t.Fatalf("Wait=%v lost context cause", first)
							}
						}
					}
					if execution.Snapshot().Graph.Err != first {
						t.Fatal("snapshot and Wait disagree")
					}
					if execution.Err() != first {
						t.Fatalf("Err=%v, Wait=%v", execution.Err(), first)
					}
					if len(finished) != 1 || <-finished != first {
						t.Fatal("expected one GraphFinished with the Wait result")
					}
					if resultMode == "success" && endpoint.pulseCheckpointDescriptor().ID.Generation != 1 {
						t.Fatal("successful Open did not install the validated record")
					}
				})
			})
		}
	}
}
