package pulse_test

import (
	"context"
	"fmt"

	"github.com/Luo-root/pulse"
	flow "github.com/Luo-root/pulse/core/flow"
)

func ExampleNew() {
	resultKey := pulse.NewKey[int]("result")
	graph, err := pulse.New("basic-workflow", "生成并读取一个值")
	if err != nil {
		panic(err)
	}
	if err := graph.Add(pulse.NewNode("produce", "生成值", nil, flow.Provides(resultKey), func(rc *pulse.RunCtx) error {
		return pulse.Set(rc, resultKey, 42)
	})); err != nil {
		panic(err)
	}
	if err := graph.Add(pulse.NewNode("consume", "读取值", flow.Requires(resultKey), nil, func(rc *pulse.RunCtx) error {
		value, err := pulse.Get(rc, resultKey)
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
