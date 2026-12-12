# 包参考

Pulse 提供图执行核心，以及可按需引入的观测和 YAML 装配包。本页按职责列出入口，便于查询配置、事件、字段和严格语义。

## 包与依赖

| 导入路径 | 职责 | 直接依赖（省略标准库） | 参考入口 |
|---|---|---|---|
| `github.com/Luo-root/pulse` | `New`、`NewNode`、`NewKey`、`NewPort`、`NewRegistry` 五个构造器 | `flow`、`internal/engine` | [快速开始](/guide/quickstart) · [当前源码](https://github.com/Luo-root/pulse) |
| `github.com/Luo-root/pulse/flow` | 工作流类型、节点读写、依赖声明、执行、流、检查点和状态视图 | `internal/engine` | [flow 包参考](/packages/flow/) |
| `github.com/Luo-root/pulse/fault` | 公开哨兵、结构化错误及错误链判据 | 无 | [fault 包参考](/packages/fault/) · [错误与排查](/reference/errors) |
| `github.com/Luo-root/pulse/observe` | 将 Observer 回调转换为结构化记录 | `flow` | [observe 包参考](/packages/observe/) |
| `github.com/Luo-root/pulse/yaml` | 根据配置装配图、生成输入计划或预览静态拓扑 | `pulse`、`flow`、`fault`、`gopkg.in/yaml.v3` | [yaml 包参考](/packages/yaml/) |

`internal/engine` 在模块内实现对象与执行逻辑，依赖 `fault`。应用通过 `pulse` 创建对象，通过 `flow` 使用它们。例如 `pulse.New` 返回 `*flow.Graph`。调用 `g.Add` 组装图，调用 `g.Validate` 检查定义。查看方法说明可运行 `go doc github.com/Luo-root/pulse/flow Graph`。 [旧入口迁移](../reference/migration.md)

## 按问题查阅

| 要查什么 | 入口 |
|---|---|
| 图定义与一次执行有什么区别，如何声明输入、读取输出？ | [核心概念](/guide/concepts) · [输入与输出](/guide/inputs-outputs) |
| 图怎样连接节点、挂载子图、处理重试与取消？ | [编排](/guide/orchestration) · [静态子图](/guide/subgraphs) · [重试与取消](/guide/retry-cancellation) |
| 某条观测事件何时产生，TraceID 与 Execution 如何区分，出口什么时候刷新？ | [observe 包参考](/packages/observe/) |
| YAML 有哪些字段，怎样登记工厂与类型，Load 和 Analyze 分别校验什么？ | [yaml 包参考](/packages/yaml/) |
| 从头接入观测或声明式装图？ | [图观测指南](/guide/observability) · [声明式装图指南](/guide/assembly) |

包参考提供完整的最小程序和查阅表。使用指南按步骤说明接入过程。子包的包参考由各自的双语 README 生成。

## 文档对应的版本

请按[安装与版本](../guide/installation.md)选择与包参考匹配的源码。
