package pulse_test

import (
	"errors"
	"io"
	"testing"
	"testing/synctest"

	p "github.com/Luo-root/pulse"
	flow "github.com/Luo-root/pulse/core/flow"
)

func TestHostStreamDistinguishesProducerEOF(t *testing.T) {
	businessErr := errors.New("upstream failed")
	for _, tc := range []struct {
		name    string
		produce error
	}{
		{name: "normal EOF"},
		{name: "producer EOF", produce: io.EOF},
		{name: "other producer failure", produce: businessErr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				g, key, ctx := hostStreamGraph(t)
				finish := make(chan struct{})
				managedPublicOK(t, flow.ProduceStream(g, "source", "", key, func(rc *p.RunCtx, _ *flow.StreamWriter[int]) error {
					select {
					case <-finish:
						return tc.produce
					case <-rc.Context().Done():
						return rc.Context().Err()
					}
				}))
				e, err := g.NewExecution(ctx, flow.Inputs{})
				managedPublicOK(t, err)
				defer e.Cancel()
				sub, err := flow.SubscribeStream(e, key)
				managedPublicOK(t, err)
				managedPublicOK(t, e.Start())
				read := make(chan error, 1)
				go func() {
					_, err := sub.Receive(ctx)
					read <- err
				}()
				synctest.Wait() // Let the host begin reading before a failure can cancel the execution.
				close(finish)
				readErr := <-read
				switch tc.produce {
				case nil:
					if readErr != io.EOF {
						t.Errorf("Receive = %v, want exact EOF", readErr)
					}
				case io.EOF:
					if readErr == io.EOF || !errors.Is(readErr, io.EOF) {
						t.Errorf("Receive = %v, want a producer failure wrapping EOF", readErr)
					}
				default:
					if readErr != tc.produce {
						t.Errorf("Receive = %v, want original producer failure %v", readErr, tc.produce)
					}
				}
				if err := e.Wait(); !errors.Is(err, tc.produce) {
					t.Errorf("Wait = %v, want %v", err, tc.produce)
				}
			})
		})
	}
}
