package pulse_test

import (
	"context"
	"fmt"

	"github.com/Luo-root/pulse"
	"github.com/Luo-root/pulse/flow"
)

func ExampleNew() {
	resultKey := pulse.NewKey[int]("result")
	graph, err := pulse.New("basic-workflow", "生成并读取一个值")
	if err != nil {
		panic(err)
	}
	if err := graph.Add(pulse.NewNode("produce", "生成值", nil, flow.Provides(resultKey), func(rc *flow.RunCtx) error {
		return flow.Set(rc, resultKey, 42)
	})); err != nil {
		panic(err)
	}
	if err := graph.Add(pulse.NewNode("consume", "读取值", flow.Requires(resultKey), nil, func(rc *flow.RunCtx) error {
		value, err := flow.Get(rc, resultKey)
		if err != nil {
			return err
		}
		fmt.Println(value)
		return nil
	})); err != nil {
		panic(err)
	}
	if err := graph.Run(context.Background(), flow.Inputs{}); err != nil {
		panic(err)
	}
	// Output: 42
}
