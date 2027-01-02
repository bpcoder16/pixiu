<p align="center">
  <img src="assets/pixiu-logo.png" width="160" alt="貔貅 Pixiu 吉祥物">
</p>

# 貔貅 · Pixiu v1.0.0

Pixiu 是一个按包使用的 Go 后端基础库。可以从一条结构化日志开始，也可以把 HTTP 入口、下游调用和数据库查询串在同一个 `context.Context` 中，查看一次请求的总耗时和各项下游耗时。

[快速开始](#快速开始) · [按场景选包](#按场景选包) · [记录下游耗时](#记录下游耗时) · [服务接入约定](#服务接入约定) · [开发与验证](#开发与验证) · [许可证](#许可证)

## 版本与兼容性

**v1.0.0 是 Pixiu 的首个正式版本。从 v1.0.0 起，后续版本将对所有已发布的公开功能保持向下兼容。** 兼容范围包括公开 API、配置项及其默认行为，以及文档约定的输入、输出和错误语义。已有应用可以继续使用原有的导入路径、调用方式和配置。

**WebSocket 握手认证的兼容性例外**　从 v1.0.8 或更早版本升级时，已配置的 `websocketx.Config.Authenticate` 回调须新增第三个参数 `clientIP string`，不用时可写成 `_ string`。[`Endpoint.ServeHTTP`](infra/websocketx/doc.go) 在认证前直接使用 `Request.RemoteAddr` 判断代理是否可信。调用方和前置中间件必须保留 HTTP Server 填写的原始对端地址，不得改写。

**Cron 耗时统计的兼容性例外**　从 v1.0.22 或更早版本升级时，[`cronx`](infra/cronx/doc.go) 默认只在任务结果中记录整轮耗时，不再累计每次下游调用的耗时。该变化不会触发编译错误；原先依赖 `logit.InfoDuration` 汇总的 Handler 需排查并在首次下游调用前执行 `ctx = logit.WithStart(ctx)`（分批汇总时每次从原任务 `ctx` 派生，如 `batchCtx := logit.WithStart(ctx)`）。单次下游调用日志不受影响。

**HTTP CookieJar 的兼容性例外**　从 v1.0.26 或更早版本升级时，[`httpcall`](infra/httpcall/doc.go) 默认关闭 CookieJar，复用客户端不会自动保存响应中的 `Set-Cookie`。依赖 Cookie 维持会话的应用须在 `OptResty` 中调用 `r.SetCookieJar(jar)`，不同用户不要共享同一个 Jar。客户端和请求显式设置的 Cookie 仍会发送。

**NATS BackOff 配置兼容性例外**　JetStream 消费者的 `BackOff` 各档时长必须大于零。升级前请检查已有配置，包含零值或负值的声明会导致整批预检失败。

**JSON 解码与 Elasticsearch 响应的兼容性例外**

- 原先使用的 `jsonx.DecodeOne` 已随包移除。处理完整报文时，先检查读取错误，再用标准库 `encoding/json` 的 `json.Unmarshal` 解码。连续读取多个值时，复用同一个 `json.Decoder`。
- [`elasticsearchx`](infra/elasticsearchx/doc.go) 需要解码的响应只允许一个完整 JSON 值及前后空白。启动验活和业务请求的非 2xx 响应超过 64 KiB 时返回错误。业务请求的 2xx 响应会完整读入内存，调用方应控制响应规模。
- Bulk 响应无效或顶层 `errors` 与逐项结果矛盾时返回零值和错误，日志省略逐项统计。此时无法确认哪些动作已执行，不应盲目整批重试。有效的逐项失败仍返回结果和 `*BulkError`。

所有公开包共用一个 Go 模块 `github.com/bpcoder16/pixiu`。顶层包彼此独立，生产代码只依赖 Go 标准库。`infra/` 提供可以组合使用的客户端、服务和中间件。应用负责选择组件、传入配置和管理资源生命周期。

## 快速开始

本项目仅支持 Linux 或类 Unix 环境（如 macOS），不支持 Windows。请使用 **Go 1.27.3 或更高版本**。在已有 Go 模块中只需执行最后一行。新建示例项目时，依次运行以下命令。

```sh
mkdir hello-pixiu
cd hello-pixiu
go mod init example.com/hello-pixiu
go get github.com/bpcoder16/pixiu/logit@v1.0.0
```

将下面的代码保存为 `main.go`，运行 `go run .`。

```go
package main

import (
	"context"

	"github.com/bpcoder16/pixiu/logit"
)

func main() {
	logger := logit.MustNew(
		logit.OptWriter(logit.Stdout()),
		logit.OptEncoder(logit.DefaultJSONEncoder),
	)
	defer logit.Close(logger)

	ctx := logit.WithContextLogID(context.Background())
	logit.AddField(ctx, logit.Str("job", "catalog-sync"))
	logger.Info(ctx, "开始同步")
	logger.Info(ctx, "同步完成")
}
```

两条日志共享同一个 `logId` 和任务名。下面省略了级别和时间戳，实际的 `logId` 由程序生成。

```jsonl
{"logId":"6943c048-b4b9-4685-9be8-b05810d34ec3","job":"catalog-sync","msg":"开始同步"}
{"logId":"6943c048-b4b9-4685-9be8-b05810d34ec3","job":"catalog-sync","msg":"同步完成"}
```

`WithContextLogID` 初始化日志字段并添加追踪 ID。`AddField` 追加的字段会出现在后续使用该上下文的日志里。需要让 Pixiu 组件也写入这个 Logger 时，在应用启动时调用 `logit.SetDefault(logger)`。

## 按场景选包

下表使用相对导入路径。点击包名可查看使用示例、参数含义和边界条件。

### 基础工具

| 包 | 用途 |
| --- | --- |
| [`logit`](logit/doc.go) | 输出文本或有序 JSON 日志，按级别分流，关联请求字段和下游耗时 |
| [`rotatefile`](rotatefile/doc.go) | 按小时或按天轮转文件，通过固定软链接访问当前文件 |
| [`conc`](conc/doc.go) | 有界并发遍历切片，或按名称汇总并发任务的结果和错误 |
| [`lifecycle`](lifecycle/doc.go) | 在统一的超时预算内，按登记的逆序关闭资源 |
| [`moneyx`](moneyx/doc.go) · [`percentx`](percentx/doc.go) | 精确换算金额和百分比，例如 `YuanToCent("19.90")` 得到 1990 分，`Parse("10.01%")` 得到 1001 个万分之一 |
| [`cryptox`](cryptox/doc.go) | 使用 HMAC-SHA256、AES-GCM 和密码学安全随机数 |
| [`httpobs`](httpobs/doc.go) | 在 HTTP 服务端与统计模块间共享请求结果和观察回调 |
| [`netx`](netx/doc.go) · [`validx`](validx/doc.go) | 查询本机 IPv4、IPv6 地址，校验 IP、HTTP URL、邮箱和中国大陆手机号等格式 |

### 配置、服务和任务

| 包 | 用途 |
| --- | --- |
| [`infra/configx`](infra/configx/doc.go) · [`infra/env`](infra/env/doc.go) | 将 YAML、TOML 或 JSON 解析到结构体，在启动时发布应用名、运行模式和时区 |
| [`infra/apprun`](infra/apprun/doc.go) | 启动多个常驻服务，统一协调停收、排空和超时取消 |
| [`infra/taskpool`](infra/taskpool/doc.go) | 在进程内排队执行异步任务，限制队列容量及工作协程数量 |
| [`infra/cronx`](infra/cronx/doc.go) | 按六字段 Cron 表达式、固定间隔或随机间隔调度任务 |

### HTTP、长连接和消息

| 包 | 用途 |
| --- | --- |
| [`infra/httpserver`](infra/httpserver/doc.go) | 为标准 `http.Handler` 配置监听地址、超时和优雅关闭 |
| [`infra/pprofx`](infra/pprofx/doc.go) | 按需采集 CPU、堆、内存分配、协程样本和执行跟踪，可选锁竞争和阻塞分析 |
| [`infra/prometheusx`](infra/prometheusx/doc.go) | 在独立注册表中采集 Go 运行时、当前进程和自定义指标，通过标准 HTTP Handler 提供给 Prometheus |
| [`infra/ginx`](infra/ginx/doc.go) | 创建 Gin 引擎，记录访问日志、恢复 panic，按需启用 CORS 和 OpenAPI 文档页 |
| [`infra/httpcall`](infra/httpcall/doc.go) | 复用 HTTP 连接池，记录调用结果和耗时，按需启用多节点轮询及故障切换 |
| [`infra/websocketx`](infra/websocketx/doc.go) | 管理 WebSocket 握手、认证回调、心跳和有界收发队列 |
| [`infra/jwtx`](infra/jwtx/doc.go) | 签发 JWT，验证签名和声明，由应用接入路由中间件 |
| [`infra/natsx`](infra/natsx/doc.go) | 使用 NATS Core 发布、订阅和请求应答，或通过 JetStream 发布、消费和确认消息 |

### 数据库和缓存

| 包 | 用途 |
| --- | --- |
| [`infra/mysqlx`](infra/mysqlx/doc.go) · [`infra/postgresqlx`](infra/postgresqlx/doc.go) | 管理连接池，通过 `MasterDB(ctx)` 和 `SlaveDB(ctx)` 显式选择主从会话 |
| [`infra/clickhousex`](infra/clickhousex/doc.go) | 通过 `DB(ctx)` 统一读写，多个等价节点共享一个连接池，支持分批写入 |
| [`infra/sqlitex`](infra/sqlitex/doc.go) | 打开 SQLite 文件或内存数据库，需要启用 cgo 并准备 C 编译器 |
| [`infra/gormx`](infra/gormx/doc.go) | 向数据访问层注入主从或单库会话，或在 LIKE 查询中按原文匹配关键词 |
| [`infra/schemamigrate`](infra/schemamigrate/doc.go) | 迁移显式登记的 GORM 模型，按记录数校准 SQL 种子数据 |
| [`infra/redisx`](infra/redisx/doc.go) · [`infra/lrucache`](infra/lrucache/doc.go) | 连接单机 Redis，或使用有容量上限和 TTL 的进程内 LRU 缓存 |

### 搜索和云服务

| 包 | 用途 |
| --- | --- |
| [`infra/elasticsearchx`](infra/elasticsearchx/doc.go) | 搜索、计数、读取和整篇写入文档，用 `Update` 部分更新、`Delete` 删除单篇文档或用 `Bulk` 批量操作。按服务端主版本选择 [v7](infra/elasticsearchx/v7/doc.go)、[v8](infra/elasticsearchx/v8/doc.go) 或 [v9](infra/elasticsearchx/v9/doc.go) 创建客户端 |
| [`infra/elasticsearchx/textsearch`](infra/elasticsearchx/textsearch/doc.go) | 用 `Query` 构建短文本和编号查询，需要组合跨词同义词与编号时用 `QueryExpanded`。两个入口只构造子句，不发送请求 |
| [`infra/aliyun/ossx`](infra/aliyun/ossx/doc.go) · [`infra/aliyun/stsx`](infra/aliyun/stsx/doc.go) | 上传和管理 OSS 对象，或通过 STS 获取临时凭据 |
| [`infra/aliyun/esx`](infra/aliyun/esx/doc.go) | 查询阿里云 Elasticsearch 实例信息，读取和更新同义词词典 |

## 记录下游耗时

下面的程序启动一个本地 HTTP 服务，调用一次健康检查接口，再输出汇总日志。它只需要本机回环端口。沿用快速开始的目录，运行以下命令，再将示例保存为 `main.go` 并执行 `go run .`。

```sh
go get github.com/bpcoder16/pixiu/infra/httpcall@v1.0.0
```

```go
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"net/http/httptest"
	"time"

	"github.com/bpcoder16/pixiu/infra/httpcall"
	"github.com/bpcoder16/pixiu/logit"
)

func main() {
	logger := logit.MustNew(
		logit.OptWriter(logit.Stdout()),
		logit.OptEncoder(logit.DefaultJSONEncoder),
	)
	logit.SetDefault(logger)

	err := checkHealth()
	if err := errors.Join(err, logit.Close(logger)); err != nil {
		log.Fatal(err)
	}
}

func checkHealth() error {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	ctx = logit.WithStart(logit.WithContextLogID(ctx))

	client, err := httpcall.New("health")
	if err != nil {
		return err
	}
	defer client.Close()
	resp, err := client.Request(ctx).Get(server.URL)
	if err != nil {
		return err
	}
	if resp.StatusCode() != http.StatusNoContent {
		return fmt.Errorf("健康检查返回 HTTP %d", resp.StatusCode())
	}
	logit.InfoDuration(ctx, "健康检查完成")
	return nil
}
```

用同一个 `logId` 可以找到两条日志。`HttpCall` 记录本次调用的地址、状态码和耗时。`健康检查完成` 中的 `HttpCall_health_1_duration_ms` 表示第一次下游调用的耗时，`total_duration_ms` 表示从 `WithStart` 到输出汇总时的总耗时。

在 Gin 服务中，直接把 `c.Request.Context()` 传给下游客户端，`ginx` 会在访问日志中汇总请求耗时。需要向下游传递已有的 `logId` 时，为 HTTP 客户端设置 `httpcall.OptPropagateLogID(true)`。

## 服务接入约定

### 客户端和退出顺序

1. **启动时创建客户端。** 对支持命名注册的可关闭客户端，串行调用 `NewNamed` 或 `NewDefault`。只有 `NewDefault` 会设置默认实例，`Default()` 和 `Named(name)` 共享该实例。
2. **请求期间复用客户端。** 每次 HTTP 调用都用 `Request(ctx)` 创建新请求。多个独立任务从同一父上下文派生时，可用 `logit.NewRequestScope(parent, id)` 为每个任务隔离日志字段并重新计时。省略 `id` 时不继承也不生成追踪 ID。只需隔离字段或重置计时时，分别使用 `logit.NewContextScope` 或 `logit.NewDurationScope`。
3. **退出时先停收，再回收资源。** `apprun` 通过 `Stop` 启动排空，`Wait(ctx)` 返回 nil 才确认完成。超时取消后，业务回调可能还在运行。确认资源不再被使用后，由所有者调用对应包的 `CloseAll`，独立 `New` 创建的客户端由创建者关闭。使用 `lifecycle.Stack` 时先登记日志关闭函数，让日志最后关闭。

### HTTP 连接池、重试和日志

- 默认客户端通过 TLS 协商 HTTP/2 或 HTTP/1.1，明文 HTTP 默认使用 HTTP/1.1。`MaxConnsPerHost` 限制每个目标的物理连接总数。设为 `1` 时，HTTP/1.1 请求依次使用连接，HTTP/2 可在同一连接上并发处理多个请求。
- 普通和详细日志均使用 `downstream_details.response_proto` 记录最后一次尝试的实际响应协议（如 `HTTP/1.1`、`HTTP/2.0`）。该次未收到响应时为空字符串。
- 普通 HTTP 客户端默认只尝试一次。集群模式下，各 HTTP 方法都可能换节点重试一次。非幂等写入请使用配置了 `DisableRetry: true` 的独立客户端。不要额外配置 Resty 重试策略。
- 先检查 Go 错误，再按最终 HTTP 状态码判断结果。Resty v2.17.2 在重试时可能复用 `SetError` 目标，导致 `resp.Error()` 保留前一次响应的字段。需要准确的错误内容时，请将最终的 JSON 错误正文 `resp.Body()` 解码到新对象，并检查解码错误。[重试与响应处理](infra/httpcall/doc.go)
- HTTP 详情日志可能包含原始请求头和正文。Redis 慢调用和错误日志默认包含命令参数，可用 `OmitLogArgs: true` 省略。文件日志使用绝对路径，可将 `rotatefile.New` 创建的文件交给 `logit.NewWriter`。

### 运行时诊断

在独立的回环端口上使用 `pprofx.New()`，例如将它作为 `httpserver.New` 的 Handler，监听 `127.0.0.1:6060`。诊断结果可能包含业务堆栈，避免将端口暴露到公网或通过业务网关转发。

请为诊断服务设置写入超时，避免慢客户端在下载普通快照时长期占用唯一的采集名额。`infra/httpserver` 的 `WriteTimeout` 默认为 15 秒。要完整采集默认的 30 秒 CPU 样本，建议显式设为 `45 * time.Second`，为前置处理和样本写出留出时间。

```sh
curl -fsS http://127.0.0.1:6060/debug/pprof/
go tool pprof 'http://127.0.0.1:6060/debug/pprof/profile?seconds=10'
go tool pprof http://127.0.0.1:6060/debug/pprof/heap
go tool pprof http://127.0.0.1:6060/debug/pprof/goroutine
curl -fsS 'http://127.0.0.1:6060/debug/pprof/goroutine?debug=2'
curl -fsS -o trace.out 'http://127.0.0.1:6060/debug/pprof/trace?seconds=3'
go tool trace trace.out
```

默认开放 `profile`、`heap`、`allocs`、`goroutine` 和 `trace`。采集请求通过校验后，若请求上下文已取消或超时，返回 `503`，正文为空。CPU 采样和执行跟踪按请求启动，采集过程中取消请求会提前结束计时。需要关闭跟踪端点时使用 `pprofx.NewWithConfig(pprofx.Config{DisableTrace: true})`。链接堆分析能力可能让 Go 保留内存分配采样，关闭端点不会改变 `runtime.MemProfileRate`。

为避免慢客户端长时间占用采集名额，`profile` 和 `trace` 在采集前统一设置响应写入期限。额外预留的时间只用于收尾，不延长采集计时。

| 端点 | 请求时长 | 写入期限 | 示例 |
|---|---|---|---|
| `profile` | 1～30 秒，默认 30 秒 | 请求时长加 3 秒，供生成、压缩和写出样本 | `profile?seconds=10` 采样 10 秒，写入期限为 13 秒 |
| `trace` | 1～5 秒，默认 1 秒 | 请求时长加 1 秒，供写完剩余数据 | `trace?seconds=3` 跟踪 3 秒，写入期限为 4 秒 |

宿主若有更严格的写入超时要求，应通过请求 Context 的 Deadline 传递绝对截止时间。`profile` 和 `trace` 会采用更早的请求截止时间。`http.Server.WriteTimeout` 只表示配置时长，`pprofx` 无法读取连接的实际剩余时间，可能覆盖中间件单独调用 `SetWriteDeadline` 设置的期限。

在中间件中沿用宿主已确定的 `deadline`，把前置处理耗时也计入超时。下面的 `h` 是 `pprofx.New()` 返回的诊断 Handler。

```go
ctx, cancel := context.WithDeadline(r.Context(), deadline)
defer cancel()
h.ServeHTTP(w, r.WithContext(ctx))
```

建议让诊断端点跳过通用响应压缩中间件，避免重复压缩已使用 gzip 的二进制 pprof 样本。包装 `http.ResponseWriter` 时应提供 `Unwrap` 或 `SetWriteDeadline`，否则只能依赖宿主设置的写入超时。超时可能导致文件不完整，请丢弃后重新采集。

排查协程堆积时优先使用 `go tool pprof` 读取默认二进制快照。需要逐个查看堆栈时再使用 `goroutine?debug=2`。该模式会暂停业务协程，缓冲区扩容时可能多次暂停并增加临时内存开销。Go 1.27 会截断超过 64 MiB 的输出。

仅锁竞争和阻塞分析默认关闭。排查时按[采样开关和退出清理示例](infra/pprofx/doc.go)启用对应项，完成后恢复配置并重启。

### Prometheus 指标

用 `prometheusx.New(prometheusx.Config{})` 创建独立注册表，调用 `Register` 登记业务采集器，再将 `Handler()` 挂载到仅供监控端访问的 `GET /metrics`。同一进程的多个模块可以共用一个实例。包内不启动监听，也不合并 Prometheus 默认注册表。[注册计数器与挂载示例](infra/prometheusx/doc.go)

默认采集 Go 运行时和当前进程指标，可通过 `DisableGoRuntime`、`DisableProcess` 分别关闭。每个实例默认最多同时处理两次抓取，超限返回 HTTP 503。可按需调整 `MaxRequestsInFlight`。

优先使用 Prometheus 原生指标。自定义采集器应支持并发，通过 `Describe` 提供完整描述符，采集失败时用 `prometheus.NewInvalidMetric` 报错。未提供描述符的采集器批量发送样本时，若同一注册表中的指标回调发生 panic，当前 Prometheus 客户端可能永久阻塞抓取。详见[自定义采集器约束](infra/prometheusx/doc.go)。

采集失败时返回 HTTP 500 和固定文本 `metrics collection failed`，已开始写出的响应遇到错误时中断传输。建议由 Handler 协商压缩，避免外层中间件重复压缩。抓取前已取消的请求返回 HTTP 503，响应正文为空。正在执行的 `Collect` 无法被强制取消，建议直接读取已有计数或快照。

Handler 通过请求上下文中的 `logit` 日志路由记录 Error 级别的 `PrometheusScrapeFailed`，其中 `err` 字段可能含内部信息或堆栈。自定义错误的 `Error()` 和宿主提供的日志回调不得 panic，否则本次日志可能缺失。

### OpenAPI 文档页

需要文档页时，用 `with_openapi` 构建应用，并给匿名导入生成文档包的 Go 文件加上同名构建标签。调用 `ginx.RegisterOpenAPI` 注册文档页、JSON 和内嵌资源。普通构建调用该函数会返回错误。[Gin 接入示例](infra/ginx/doc.go)

## 开发与验证

在仓库根目录运行以下命令。全量测试需要启用 cgo、安装 C 编译器并允许监听本机回环端口。

```sh
go build ./...
make test
make test-race
```

两组测试均覆盖普通构建和 `ginx` 的 `with_openapi` 构建。[README 示例测试](readme_test.go)会编译本页的完整 Go 程序。连接外部 MySQL、ClickHouse 和 Elasticsearch 的集成测试需要单独配置测试环境，未配置时跳过。

## 许可证

Pixiu 采用 [Apache License 2.0](LICENSE)。Go 依赖、内嵌前端资源及其许可和署名见[第三方软件声明](THIRD_PARTY_NOTICES.md)。
