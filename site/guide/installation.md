# 安装与版本

本页帮助你选择与文档匹配的版本、建立 Go 模块，并确认实际使用的依赖。完成后可继续[快速开始](quickstart.md)。

## 环境要求

Pulse 需要 **Go 1.26.0 或更新版本**，与 Durable 统一。执行以下命令确认工具链：

```sh
go version
```

执行引擎和 `pulse/observe` 都无需第三方运行依赖。`pulse/yaml` 使用 `gopkg.in/yaml.v3`。

## 选择版本

| 版本 | 适用情况 | 对应资料 |
| --- | --- | --- |
| 发布标签 | 使用已发布版本 | 从 [Releases](https://github.com/Luo-root/pulse/releases) 选择标签，并查阅该标签下的文档 |
| `main` | 跟随主线 | [主线源码](https://github.com/Luo-root/pulse/tree/main) |
| 本地检出 | 使用与正在阅读的文档完全对应的源码运行示例 | 按下方步骤设置本地替换 |

文档和示例描述同一份源码。`go get github.com/Luo-root/pulse@main` 会将当前主线解析为具体版本并写入 `go.mod`。若要固定已发布的版本，将命令中的 `main` 改为对应标签。

## 建立示例模块

在准备保存示例的目录执行：

```sh
mkdir pulse-example
cd pulse-example
go mod init example.com/pulse-example
```

按上表选择依赖。使用本地检出时，按下节配置本地替换。将[快速开始](quickstart.md)中的程序保存为 `main.go`，然后执行：

```sh
go mod tidy
go run .
```

`go.mod` 和 `go.sum` 应纳入应用的版本管理，使团队与 CI 使用同一份依赖。

## 使用匹配的本地源码

先取得包含所需改动、并与本文档一起提供的源码检出。下面假设目录名为 `pulse`，示例模块 `pulse-example` 与它相邻。在示例模块中设置本地替换：

```sh
go mod edit -replace=github.com/Luo-root/pulse=../pulse
```

保存示例 `main.go` 后执行：

```sh
go mod tidy
go list -m github.com/Luo-root/pulse
go run .
```

此时输出中的 `=> ../pulse` 才说明实际使用了这份本地源码；`go.mod` 左侧即使保留旧版本，也不代表运行的还是旧实现。相对路径按你的目录布局调整。正式应用不要提交只在个人机器上存在的替换路径；改动合入后先移除替换，再选择包含该改动的公开提交并提交解析出的版本：

```sh
go mod edit -dropreplace=github.com/Luo-root/pulse
go get github.com/Luo-root/pulse@main
```

## 核对实际依赖

```sh
go list -m -json github.com/Luo-root/pulse
```

无本地替换时，核对 Version 对应的公开提交；有替换时，核对 Replace.Dir 是否指向与文档匹配的检出。另检查 `go.work` 是否有意覆盖模块选择。独立验收公共依赖时，可设置进程级 `GOWORK=off`，但它不会移除 `go.mod` 内的 replace，二者须分别检查；不要为一次检查修改全局 Go 设置。

## 包与导入路径

各包都属于同一 Go 模块。用 `core/flow` 装配、运行工作流和读取结果。根包 `pulse` 提供基础构造器和节点槽位读写便捷入口。流和检查点也从 `core/flow` 取用，错误、观测和 YAML 装配分别由各自的包提供。

```go
import (
	"github.com/Luo-root/pulse"
	pulseerrors "github.com/Luo-root/pulse/core/errors"
	flow "github.com/Luo-root/pulse/core/flow"
	"github.com/Luo-root/pulse/observe"
	pulseyaml "github.com/Luo-root/pulse/yaml"
)
```

实际程序只保留使用到的包，避免 Go 的未使用导入错误。如何选择与使用可选包见[包参考](../packages/index.md)。

## 常见问题

**编译器提示构造函数或 `Run` 参数不匹配。** 先核对实际源码。旧 tag、早期开发快照与本站 API 不同；五个节点语法糖现在都在 `id` 后接 `description`，允许空字符串。尚未合并的改动必须使用对应本地检出。

**工具链下载失败。** 请使用 Go 1.26.0+，并检查工具链和模块下载网络配置。Pulse 运行本身不需要在线服务或凭据。

**需要跨进程恢复。** 继续阅读[检查点桥](../reference/checkpoint.md)，并在独立的 [Durable 仓库](https://github.com/Luo-root/pulse-durable)按其安装说明引入恢复层。Pulse 核心不负责保存历史执行记录。

下一步：[运行第一个工作流](quickstart.md)。
