package flow_test

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/Luo-root/pulse"
	"github.com/Luo-root/pulse/flow"
)

func ExampleProduceStream() {
	numbers := pulse.NewKey[flow.Stream[int]]("numbers")
	left := pulse.NewKey[flow.Stream[int]]("left")
	right := pulse.NewKey[flow.Stream[int]]("right")
	g, err := pulse.New("stream-demo", "一个额度的受管广播", flow.WithMaxRunning(1))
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

func ExampleSub() {
	// 子图只通过声明端口接线；downloaded 和 wordCount 留在子图内部。
	childInput := pulse.NewKey[string]("document")
	downloaded := pulse.NewKey[string]("downloaded")
	wordCount := pulse.NewKey[int]("word-count")
	childOutput := pulse.NewKey[string]("summary")
	child, err := pulse.New("document-pipeline", "下载、提取、摘要")
	if err != nil {
		panic(err)
	}
	if err := child.DeclareInput(pulse.NewPort(childInput)); err != nil {
		panic(err)
	}
	if err := child.DeclareOutput(pulse.NewPort(childOutput)); err != nil {
		panic(err)
	}
	calls := [3]int{}
	for _, node := range []*flow.Node{
		pulse.NewNode("download", "用输入文本模拟下载", flow.Requires(childInput), flow.Provides(downloaded), func(rc *flow.RunCtx) error {
			calls[0]++
			text, err := flow.Get(rc, childInput)
			if err != nil {
				return err
			}
			return flow.Set(rc, downloaded, text)
		}),
		pulse.NewNode("extract", "提取单词数", flow.Requires(downloaded), flow.Provides(wordCount), func(rc *flow.RunCtx) error {
			calls[1]++
			text, err := flow.Get(rc, downloaded)
			if err != nil {
				return err
			}
			return flow.Set(rc, wordCount, len(strings.Fields(text)))
		}),
		pulse.NewNode("summarize", "生成摘要", flow.Requires(wordCount), flow.Provides(childOutput), func(rc *flow.RunCtx) error {
			calls[2]++
			count, err := flow.Get(rc, wordCount)
			if err != nil {
				return err
			}
			return flow.Set(rc, childOutput, fmt.Sprintf("%d words", count))
		}),
	} {
		if err := child.Add(node); err != nil {
			panic(err)
		}
	}

	input := pulse.NewKey[string]("source")
	output := pulse.NewKey[string]("result")
	g, err := pulse.New("documents", "把整张子图作为一步")
	if err != nil {
		panic(err)
	}
	if err := g.DeclareInput(pulse.NewPort(input)); err != nil {
		panic(err)
	}
	if err := g.DeclareOutput(pulse.NewPort(output)); err != nil {
		panic(err)
	}
	if err := flow.Sub(g, "process", "处理一份文档", []flow.SubBind{
		flow.In(input, childInput),
		flow.Out(childOutput, output),
	}, child); err != nil {
		panic(err)
	}

	// 同一份父/子图定义跑两次：每次创建新的 Execution，业务节点也各执行一次。
	for _, text := range []string{"data driven workflow", "second run"} {
		var in flow.Inputs
		if err := flow.Seed(&in, input, text); err != nil {
			panic(err)
		}
		e, err := g.NewExecution(context.Background(), in)
		if err != nil {
			panic(err)
		}
		if err := e.Start(); err != nil {
			panic(err)
		}
		if err := e.Wait(); err != nil {
			panic(err)
		}
		value, state, err := flow.ReadOutput(e, output)
		if err != nil {
			panic(err)
		}
		fmt.Println("result:", value, state)
	}
	fmt.Println("download/extract/summarize calls:", calls)
	// Output:
	// result: 3 words ready
	// result: 2 words ready
	// download/extract/summarize calls: [2 2 2]
}

func ExampleReadOutput() {
	input := pulse.NewKey[int]("input")
	output := pulse.NewKey[int]("output")
	g, err := pulse.New("double", "读取本轮声明出口")
	if err != nil {
		panic(err)
	}
	if err := g.DeclareInput(pulse.NewPort(input)); err != nil {
		panic(err)
	}
	if err := g.DeclareOutput(pulse.NewPort(output)); err != nil {
		panic(err)
	}
	if err := g.Add(pulse.NewNode("double", "负数没有结果", flow.Requires(input), flow.Provides(output), func(rc *flow.RunCtx) error {
		v, err := flow.Get(rc, input)
		if err != nil {
			return err
		}
		if v < 0 {
			return flow.Skip(rc, output)
		}
		return flow.Set(rc, output, v*2)
	})); err != nil {
		panic(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	for _, v := range []int{3, -1} {
		var in flow.Inputs
		if err := flow.Seed(&in, input, v); err != nil {
			panic(err)
		}
		e, err := g.NewExecution(ctx, in)
		if err != nil {
			panic(err)
		}
		if err := e.Start(); err != nil {
			panic(err)
		}
		if err := e.Wait(); err != nil {
			panic(err)
		}
		value, state, err := flow.ReadOutput(e, output)
		if err != nil {
			panic(err)
		}
		switch state {
		case flow.SlotStateReady:
			fmt.Println("result:", value)
		case flow.SlotStateSkipped:
			fmt.Println("result: skipped")
		}
	}
	// Output:
	// result: 6
	// result: skipped
}
