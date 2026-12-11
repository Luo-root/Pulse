# 包参考

Pulse 提供图执行核心，以及可按需引入的观测和 YAML 装配包。本页按职责列出入口，便于查询配置、事件、字段和严格语义。

## 包与依赖

| 导入路径 | 职责 | 依赖 | 参考入口 |
|---|---|---|---|
| `github.com/Luo-root/pulse` | 普通工作流的定义、装配、运行与结果读取入口 | 标准库、同模块的 `core/flow` | [Go API 文档](https://pkg.go.dev/github.com/Luo-root/pulse) · [当前源码](https://github.com/Luo-root/pulse) |
| `github.com/Luo-root/pulse/core/flow` | 图定义、执行、节点与端口、子图、切面、流、检查点桥和状态视图 | 标准库、同模块的 `core/errors` | [core/flow 包参考](/packages/core/flow/) |
| `github.com/Luo-root/pulse/core/errors` | 公开哨兵、结构化错误及错误链判据 | 标准库 | [core/errors 包参考](/packages/core/errors/) · [错误与排查](/reference/errors) |
| `github.com/Luo-root/pulse/observe` | 将 Observer 回调转换为结构化 Record，输出文本、slog、内存或异步记录 | `core/flow`、标准库 | [observe 包参考](/packages/observe/) |
| `github.com/Luo-root/pulse/yaml` | 按登记的 Run 执行体装配 YAML 图，生成输入计划或静态拓扑 | `core/flow`、`core/errors`、`gopkg.in/yaml.v3`、标准库 | [yaml 包参考](/packages/yaml/) |

只导入根包即可完成普通工作流。使用流、检查点、Registry、事件接入或显式引用状态视图类型时，导入 `core/flow`。`observe` 和 `yaml` 直接依赖 `core/flow`，两者可独立使用。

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
