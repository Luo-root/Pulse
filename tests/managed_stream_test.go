package pulse_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Luo-root/pulse"
	"github.com/Luo-root/pulse/fault"
	"github.com/Luo-root/pulse/flow"
)

func managedPublicOK(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func managedPublicGraph(t *testing.T, id string, opts ...flow.Option) *flow.Graph {
	t.Helper()
	g, err := pulse.New(id, "", opts...)
	managedPublicOK(t, err)
	return g
}

func managedPublicContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func TestManagedNewNodePipeline(t *testing.T) {
	for _, limit := range []int{0, 1} {
		t.Run(fmt.Sprint(limit), func(t *testing.T) {
			g := managedPublicGraph(t, "pipeline", flow.WithMaxRunning(limit))
			input, output := pulse.NewKey[flow.Stream[int]]("input"), pulse.NewKey[flow.Stream[int]]("output")
			var got []int
			managedPublicOK(t, g.Add(pulse.NewNode("source", "", nil, flow.Provides(input), func(rc *flow.RunCtx) error {
				writer, err := flow.OpenStream(rc, input)
				if err != nil {
					return err
				}
				for i := 1; i <= 8; i++ {
					if err := writer.Send(i); err != nil {
						return err
					}
				}
				return nil
			})))
			managedPublicOK(t, g.Add(pulse.NewNode("map", "", flow.Requires(input), flow.Provides(output), func(rc *flow.RunCtx) error {
				stream, err := flow.Get(rc, input)
				if err != nil {
					return err
				}
				writer, err := flow.OpenStream(rc, output)
				if err != nil {
					return err
				}
				for {
					delivery, err := stream.Receive(rc)
					if err == io.EOF {
						return nil
					}
					if err != nil {
						return err
					}
					if err := writer.Send(delivery.Value * 2); err != nil {
						return err
					}
					if err := delivery.Ack(); err != nil {
						return err
					}
				}
			})))
			managedPublicOK(t, g.Add(pulse.NewNode("sink", "", flow.Requires(output), nil, func(rc *flow.RunCtx) error {
				stream, err := flow.Get(rc, output)
				if err != nil {
					return err
				}
				for {
					delivery, err := stream.Receive(rc)
					if err == io.EOF {
						return nil
					}
					if err != nil {
						return err
					}
					got = append(got, delivery.Value)
					if err := delivery.Ack(); err != nil {
						return err
					}
				}
			})))
			managedPublicOK(t, g.Run(managedPublicContext(t), flow.Inputs{}))
			if want := []int{2, 4, 6, 8, 10, 12, 14, 16}; !reflect.DeepEqual(got, want) {
				t.Fatalf("pipeline = %v, want %v", got, want)
			}
		})
	}
}

func TestManagedRuntimeAliasReaderGroups(t *testing.T) {
	for _, independent := range []bool{false, true} {
		t.Run(fmt.Sprint(independent), func(t *testing.T) {
			g := managedPublicGraph(t, "runtime-alias")
			original, alias := pulse.NewKey[flow.Stream[int]]("original"), pulse.NewKey[flow.Stream[int]]("alias")
			managedPublicOK(t, g.Add(pulse.NewNode("source", "", nil, flow.Provides(original, alias), func(rc *flow.RunCtx) error {
				writer, err := flow.OpenStream(rc, original)
				if err != nil {
					return err
				}
				stream, err := flow.Get(rc, original)
				if err != nil {
					return err
				}
				if err := flow.Set(rc, alias, stream); err != nil {
					return err
				}
				for value := 1; value <= 3; value++ {
					if err := writer.Send(value); err != nil {
						return err
					}
				}
				return nil
			})))
			var got []int
			if independent {
				managedPublicOK(t, flow.ConsumeStream(g, "first", "", original, func(*flow.RunCtx, int) error { return nil }))
				managedPublicOK(t, flow.ConsumeStream(g, "second", "", alias, func(*flow.RunCtx, int) error { return nil }))
			} else {
				managedPublicOK(t, g.Add(pulse.NewNode("reader", "", flow.Requires(original, alias), nil, func(rc *flow.RunCtx) error {
					keys := flow.Keys(original, alias)
					for {
						stream, err := flow.Get(rc, keys[len(got)%len(keys)])
						if err != nil {
							return err
						}
						delivery, err := stream.Receive(rc)
						if err == io.EOF {
							return nil
						}
						if err != nil {
							return err
						}
						got = append(got, delivery.Value)
						if err := delivery.Ack(); err != nil {
							return err
						}
					}
				})))
			}
			managedPublicOK(t, g.Validate().Err())
			exec, err := g.NewExecution(managedPublicContext(t), flow.Inputs{})
			managedPublicOK(t, err)
			defer exec.Cancel()
			managedPublicOK(t, exec.Start())
			err = exec.Wait()
			if independent {
				if err == nil || !strings.Contains(err.Error(), "independent readers") || !strings.Contains(err.Error(), `"original"`) ||
					!strings.Contains(err.Error(), `"first"`) || !strings.Contains(err.Error(), `"second"`) {
					t.Fatalf("two independent aliases: Wait = %v", err)
				}
				return
			}
			managedPublicOK(t, err)
			if !reflect.DeepEqual(got, []int{1, 2, 3}) {
				t.Fatalf("one reader using both keys got %v", got)
			}
		})
	}
}

func TestManagedEmptyIsReadyAndUnopenedIsSkipped(t *testing.T) {
	for _, opened := range []bool{false, true} {
		t.Run(fmt.Sprint(opened), func(t *testing.T) {
			g := managedPublicGraph(t, "empty")
			key := pulse.NewKey[flow.Stream[int]]("messages")
			var entered atomic.Int32
			managedPublicOK(t, g.Add(pulse.NewNode("source", "", nil, flow.Provides(key), func(rc *flow.RunCtx) error {
				if opened {
					_, err := flow.OpenStream(rc, key)
					return err
				}
				return nil
			})))
			managedPublicOK(t, g.Add(pulse.NewNode("sink", "", flow.Requires(key), nil, func(rc *flow.RunCtx) error {
				entered.Add(1)
				stream, err := flow.Get(rc, key)
				if err != nil {
					return err
				}
				if _, err := stream.Receive(rc); err != io.EOF {
					return fmt.Errorf("empty stream Receive = %v", err)
				}
				if got := stream.Snapshot(); got.Terminal != flow.StreamCompleted || got.Err != nil || got.LastSequence != 0 {
					return fmt.Errorf("empty stream terminal = %+v", got)
				}
				return nil
			})))
			e, err := g.NewExecution(managedPublicContext(t), flow.Inputs{})
			managedPublicOK(t, err)
			managedPublicOK(t, e.Start())
			managedPublicOK(t, e.Wait())
			want := int32(0)
			if opened {
				want = 1
			}
			if entered.Load() != want {
				t.Fatalf("sink entered %d times, want %d", entered.Load(), want)
			}
		})
	}
}

func TestManagedProducerEOFIsNotNormalReceiveEOF(t *testing.T) {
	g := managedPublicGraph(t, "producer-eof")
	key := pulse.NewKey[flow.Stream[int]]("stream")
	readerReady := make(chan struct{})
	endpoint := make(chan flow.Stream[int], 1)
	readErr := make(chan error, 1)
	managedPublicOK(t, flow.ProduceStream(g, "source", "", key, func(rc *flow.RunCtx, _ *flow.StreamWriter[int]) error {
		select {
		case <-readerReady:
			return io.EOF
		case <-rc.Context().Done():
			return rc.Context().Err()
		}
	}))
	managedPublicOK(t, g.Add(pulse.NewNode("sink", "", flow.Requires(key), nil, func(rc *flow.RunCtx) error {
		stream, err := flow.Get(rc, key)
		if err != nil {
			return err
		}
		endpoint <- stream
		close(readerReady)
		_, err = stream.Receive(rc)
		readErr <- err
		return err
	})))
	ctx := managedPublicContext(t)
	e, err := g.NewExecution(ctx, flow.Inputs{})
	managedPublicOK(t, err)
	managedPublicOK(t, e.Start())
	var stream flow.Stream[int]
	select {
	case err = <-readErr:
		stream = <-endpoint
	case <-ctx.Done():
		t.Fatalf("waiting for Receive: %v", ctx.Err())
	}
	if err == io.EOF || !errors.Is(err, io.EOF) {
		t.Fatalf("Receive = %v, want a wrapped EOF cause", err)
	}
	if err := e.Wait(); !errors.Is(err, io.EOF) {
		t.Fatalf("execution = %v, want EOF cause", err)
	}
	if got := stream.Snapshot(); got.Terminal != flow.StreamFailed || got.Err != io.EOF {
		t.Fatalf("snapshot = %+v, want failed EOF", got)
	}
	if err := e.Err(); !errors.Is(err, io.EOF) {
		t.Fatalf("execution error = %v, want EOF cause", err)
	}
}

func TestManagedFullChainFailureNeverLooksLikeEOF(t *testing.T) {
	g := managedPublicGraph(t, "late-failure")
	key := pulse.NewKey[flow.Stream[int]]("messages")
	bodyReturned, release := make(chan struct{}), make(chan struct{})
	observed := make(chan error, 1)
	endpoint := make(chan flow.Stream[int], 1)
	late := errors.New("failure after source body returned")
	aspect := func(rc *flow.RunCtx, next func(*flow.RunCtx) error) error {
		if err := next(rc); err != nil {
			return err
		}
		close(bodyReturned)
		select {
		case <-release:
			return late
		case <-rc.Context().Done():
			return rc.Context().Err()
		}
	}
	managedPublicOK(t, g.Add(pulse.NewNode("source", "", nil, flow.Provides(key), func(rc *flow.RunCtx) error {
		_, err := flow.OpenStream(rc, key)
		return err
	}, aspect)))
	managedPublicOK(t, g.Add(pulse.NewNode("sink", "", flow.Requires(key), nil, func(rc *flow.RunCtx) error {
		stream, err := flow.Get(rc, key)
		if err != nil {
			return err
		}
		endpoint <- stream
		_, err = stream.Receive(rc)
		observed <- err
		return err
	})))
	ctx := managedPublicContext(t)
	e, err := g.NewExecution(ctx, flow.Inputs{})
	managedPublicOK(t, err)
	managedPublicOK(t, e.Start())
	var stream flow.Stream[int]
	select {
	case stream = <-endpoint:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	select {
	case <-bodyReturned:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	select {
	case <-stream.Done():
		t.Fatal("stream completed before the outer aspect returned")
	case err := <-observed:
		t.Fatalf("consumer saw a premature terminal: %v", err)
	default:
	}
	close(release)
	if err := e.Wait(); !errors.Is(err, late) {
		t.Fatalf("execution failure = %v", err)
	}
	if err := <-observed; !errors.Is(err, late) || errors.Is(err, io.EOF) {
		t.Fatalf("consumer saw %v, want producer failure", err)
	}
	if got := stream.Snapshot(); got.Terminal != flow.StreamFailed || !errors.Is(got.Err, late) {
		t.Fatalf("stream terminal = %+v", got)
	}
}

func TestManagedMessagesSelectWithOneQuota(t *testing.T) {
	g := managedPublicGraph(t, "select", flow.WithMaxRunning(1))
	key := pulse.NewKey[flow.Stream[int]]("messages")
	managedPublicOK(t, g.Add(pulse.NewNode("source", "", nil, flow.Provides(key), func(rc *flow.RunCtx) error {
		writer, err := flow.OpenStream(rc, key)
		if err != nil {
			return err
		}
		for i := 1; i <= 5; i++ {
			if err := writer.Send(i); err != nil {
				return err
			}
		}
		return nil
	})))
	var values []int
	managedPublicOK(t, g.Add(pulse.NewNode("sink", "", flow.Requires(key), nil, func(rc *flow.RunCtx) error {
		stream, err := flow.Get(rc, key)
		if err != nil {
			return err
		}
		messages, err := stream.Messages(rc)
		if err != nil {
			return err
		}
		for {
			var delivery flow.Delivery[int]
			var ok bool
			if err := rc.WaitStream(func(ctx context.Context) error {
				select {
				case delivery, ok = <-messages:
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			}); err != nil {
				return err
			}
			if !ok {
				return stream.Snapshot().Err
			}
			values = append(values, delivery.Value)
			if err := delivery.Ack(); err != nil {
				return err
			}
		}
	})))
	managedPublicOK(t, g.Run(managedPublicContext(t), flow.Inputs{}))
	if want := []int{1, 2, 3, 4, 5}; !reflect.DeepEqual(values, want) {
		t.Fatalf("native select values = %v", values)
	}
}

func TestManagedExplicitStopIsNormal(t *testing.T) {
	g := managedPublicGraph(t, "stopped", flow.WithMaxRunning(1))
	key := pulse.NewKey[flow.Stream[int]]("messages")
	endpoint := make(chan flow.Stream[int], 1)
	managedPublicOK(t, g.Add(pulse.NewNode("source", "", nil, flow.Provides(key), func(rc *flow.RunCtx) error {
		writer, err := flow.OpenStream(rc, key)
		if err != nil {
			return err
		}
		for i := 0; ; i++ {
			if err := writer.Send(i); errors.Is(err, fault.ErrStreamStopped) {
				return nil
			} else if err != nil {
				return err
			}
		}
	})))
	managedPublicOK(t, g.Add(pulse.NewNode("sink", "", flow.Requires(key), nil, func(rc *flow.RunCtx) error {
		stream, err := flow.Get(rc, key)
		if err != nil {
			return err
		}
		if _, err := stream.Receive(rc); err != nil {
			return err
		}
		endpoint <- stream
		return stream.Stop(rc)
	})))
	managedPublicOK(t, g.Run(managedPublicContext(t), flow.Inputs{}))
	if got := (<-endpoint).Snapshot(); got.Terminal != flow.StreamStopped || got.Err != nil || got.AckedThrough != 0 || got.InFlight != 0 {
		t.Fatalf("explicit stop became failure or acknowledgement: %+v", got)
	}
}

func TestManagedReaderCannotSilentlyAbandonStream(t *testing.T) {
	for _, waitProduction := range []bool{false, true} {
		t.Run(fmt.Sprint(waitProduction), func(t *testing.T) {
			g := managedPublicGraph(t, "abandoned")
			key := pulse.NewKey[flow.Stream[int]]("messages")
			managedPublicOK(t, g.Add(pulse.NewNode("source", "", nil, flow.Provides(key), func(rc *flow.RunCtx) error {
				writer, err := flow.OpenStream(rc, key)
				if err != nil {
					return err
				}
				if err := writer.Send(1); err != nil {
					return err
				}
				if !waitProduction {
					return writer.Send(2)
				}
				return nil
			})))
			managedPublicOK(t, g.Add(pulse.NewNode("sink", "", flow.Requires(key), nil, func(rc *flow.RunCtx) error {
				if waitProduction {
					stream, err := flow.Get(rc, key)
					if err != nil {
						return err
					}
					return rc.WaitStream(func(ctx context.Context) error {
						select {
						case <-stream.Done():
							return nil
						case <-ctx.Done():
							return ctx.Err()
						}
					})
				}
				return nil // 连 Get 都没调用，也不能遗弃 Requires 的读取义务。
			})))
			if err := g.Run(managedPublicContext(t), flow.Inputs{}); err == nil || !strings.Contains(err.Error(), "reading obligations") {
				t.Fatalf("abandoned stream = %v", err)
			}
		})
	}
}

func TestManagedFanOutWorkerExitHandsDeliveryToRemainingWorker(t *testing.T) {
	g := managedPublicGraph(t, "handoff", flow.WithMaxRunning(1))
	key := pulse.NewKey[flow.Stream[int]]("messages")
	outs := flow.Keys(pulse.NewKey[int]("first"), pulse.NewKey[int]("second"))
	managedPublicOK(t, g.DeclareOutput(pulse.NewPort(outs[1])))
	managedPublicOK(t, g.Add(pulse.NewNode("source", "", nil, flow.Provides(key), func(rc *flow.RunCtx) error {
		writer, err := flow.OpenStream(rc, key, flow.WithBuffer(2))
		if err != nil {
			return err
		}
		if err := writer.Send(1); err != nil {
			return err
		}
		return writer.Send(2)
	})))
	firstTaken := make(chan struct{})
	old := make(chan flow.Delivery[int], 1)
	managedPublicOK(t, flow.FanOut(g, "workers", "", key, outs, func(rc *flow.RunCtx, shard int, stream flow.Stream[int]) (int, error) {
		if shard == 1 {
			delivery, err := stream.Receive(rc)
			if err != nil {
				return 0, err
			}
			old <- delivery
			close(firstTaken)
			return 0, nil
		}
		if err := rc.WaitStream(func(ctx context.Context) error {
			select {
			case <-firstTaken:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}); err != nil {
			return 0, err
		}
		sum := 0
		for {
			delivery, err := stream.Receive(rc)
			if err == io.EOF {
				return sum, nil
			}
			if err != nil {
				return 0, err
			}
			sum += delivery.Value
			if err := delivery.Ack(); err != nil {
				return 0, err
			}
		}
	}))
	e, err := g.NewExecution(managedPublicContext(t), flow.Inputs{})
	managedPublicOK(t, err)
	managedPublicOK(t, e.Start())
	managedPublicOK(t, e.Wait())
	if got, _, err := flow.ReadOutput(e, outs[1]); err != nil || got != 3 {
		t.Fatalf("remaining worker result = (%d, %v)", got, err)
	}
	if err := (<-old).Ack(); !errors.Is(err, fault.ErrDeliveryExpired) {
		t.Fatalf("exited worker still confirms handed-off message: %v", err)
	}
}

func TestManagedDefinitionRunsSeparately(t *testing.T) {
	g := managedPublicGraph(t, "reusable")
	seed := pulse.NewKey[int]("seed")
	key := pulse.NewKey[flow.Stream[int]]("messages")
	result := pulse.NewKey[int]("sum")
	managedPublicOK(t, g.DeclareInput(pulse.NewPort(seed)))
	managedPublicOK(t, g.DeclareOutput(pulse.NewPort(result)))
	managedPublicOK(t, g.Add(pulse.NewNode("source", "", flow.Requires(seed), flow.Provides(key), func(rc *flow.RunCtx) error {
		value, err := flow.Get(rc, seed)
		if err != nil {
			return err
		}
		writer, err := flow.OpenStream(rc, key)
		if err != nil {
			return err
		}
		for i := 0; i < 4; i++ {
			if err := writer.Send(value + i); err != nil {
				return err
			}
		}
		return nil
	})))
	managedPublicOK(t, g.Add(pulse.NewNode("sink", "", flow.Requires(key), flow.Provides(result), func(rc *flow.RunCtx) error {
		stream, err := flow.Get(rc, key)
		if err != nil {
			return err
		}
		sum := 0
		for {
			delivery, err := stream.Receive(rc)
			if err == io.EOF {
				return flow.Set(rc, result, sum)
			}
			if err != nil {
				return err
			}
			sum += delivery.Value
			if err := delivery.Ack(); err != nil {
				return err
			}
		}
	})))
	ctx := managedPublicContext(t)
	run := func(value int) error {
		var inputs flow.Inputs
		if err := flow.Seed(&inputs, seed, value); err != nil {
			return err
		}
		e, err := g.NewExecution(ctx, inputs)
		if err != nil {
			return err
		}
		if err := e.Start(); err != nil {
			return err
		}
		if err := e.Wait(); err != nil {
			return err
		}
		got, state, err := flow.ReadOutput(e, result)
		if err != nil {
			return err
		}
		if got != 4*value+6 || state != flow.SlotStateReady {
			return fmt.Errorf("run %d got (%d, %v)", value, got, state)
		}
		return nil
	}
	managedPublicOK(t, run(1))
	managedPublicOK(t, run(10))
	var wg sync.WaitGroup
	errors := make(chan error, 4)
	for _, value := range []int{100, 200, 300, 400} {
		wg.Go(func() { errors <- run(value) })
	}
	wg.Wait()
	close(errors)
	for err := range errors {
		managedPublicOK(t, err)
	}
}
