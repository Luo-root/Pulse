package pulse_test

import (
	"context"
	"fmt"
	"time"

	flow "github.com/Luo-root/pulse/core/flow"
)

func ExampleProduceStream() {
	numbers := flow.NewKey[flow.Stream[int]]("numbers")
	left := flow.NewKey[flow.Stream[int]]("left")
	right := flow.NewKey[flow.Stream[int]]("right")
	g, err := flow.New("stream-demo", "一个额度的受管广播", flow.WithMaxRunning(1))
	if err != nil {
		panic(err)
	}
	if err := flow.ProduceStream(g, "source", "生成数字", numbers,
		func(rc *flow.RunCtx, writer *flow.StreamWriter[int]) error {
			for _, value := range []int{1, 2, 3} {
				if err := writer.Send(value); err != nil {
					return err
				}
			}
			return nil
		}, flow.WithBuffer(1)); err != nil {
		panic(err)
	}
	if err := flow.TeeStream(g, "broadcast", "复制到两路", numbers, flow.Keys(left, right)); err != nil {
		panic(err)
	}
	var leftSum, rightSum int
	if err := flow.ConsumeStream(g, "left-sink", "累计左路", left,
		func(rc *flow.RunCtx, value int) error {
			leftSum += value
			return nil
		}); err != nil {
		panic(err)
	}
	if err := flow.ConsumeStream(g, "right-sink", "累计右路", right,
		func(rc *flow.RunCtx, value int) error {
			rightSum += value
			return nil
		}); err != nil {
		panic(err)
	}
	if err := g.Validate().Err(); err != nil {
		panic(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := g.Run(ctx, flow.Inputs{}); err != nil {
		panic(err)
	}
	fmt.Printf("left=%d right=%d\n", leftSum, rightSum)
	// Output:
	// left=6 right=6
}
