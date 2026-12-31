// Package httpcall 提供可复用的 HTTP 下游客户端，统一记录调用日志与耗时。
// 它位于基础功能层，依赖 logit、Resty v2 和 golang.org/x/net/http2。
//
// # 独立客户端与连接池
//
// 应用启动时通过 option 完成 Resty 配置，后续请求复用该实例和连接池。
// 以下初始化示例需导入 net/http、time、github.com/go-resty/resty/v2 和
// github.com/bpcoder16/pixiu/infra/httpcall：
//
//	client, err := httpcall.New("inventory",
//	    httpcall.OptBaseURL("https://inventory.example.com"),
//	    httpcall.OptLogDetails(true), // 按需记录请求和响应的详细信息
//	    httpcall.OptPropagateLogID(true), // 按需向下游传递已有 logId
//	    httpcall.OptResty(func(r *resty.Client) {
//	        // CookieJar 默认关闭。需要维持同一会话时可调用 r.SetCookieJar(jar)。
//	        // 克隆默认 Transport，保留 Resty 的其他传输配置。
//	        transport := r.GetClient().Transport.(*http.Transport).Clone()
//	        transport.MaxIdleConns = 100 // 所有目标合计的空闲连接上限
//	        transport.MaxIdleConnsPerHost = 10 // 每目标空闲连接上限
//	        transport.MaxConnsPerHost = 50 // 每目标总连接上限，含拨号中、使用中和空闲连接
//	        transport.IdleConnTimeout = 90 * time.Second // 每条连接连续空闲多久后关闭
//	        r.SetTransport(transport)
//
//	        r.SetTimeout(90 * time.Second)
//	    }),
//	)
//	if err != nil {
//	    return err
//	}
//	defer client.Close()
//
// 普通客户端只能通过 OptBaseURL 设置基地址。它与 OptCluster 互斥，
// 两者均只接受可带路径前缀的 HTTP(S) 基地址。配置任一选项后，请求只能使用相对路径，
// 不允许完整 URL、以 // 开头的地址或 SRV 选址。
// 显式设置的 Host 必须与选中目标的主机名和端口一致（忽略大小写）。
// 客户端在 OnBeforeRequest 阶段、PreRequestHook 执行前校验 Host。
// 仅通过 Header.Get("Host") 读取首值，请求值为空时校验客户端的值。
// 不支持非规范键名或多值 Host。
// PreRequestHook 等后续钩子不得改写 Host 或请求目标，客户端不会再次校验。
// 客户端直接返回重定向响应，不自动跟随跳转。
// 两者均未配置时，请传入完整的 HTTP(S) URL，可自定义 Host，重定向沿用默认策略或通过 OptResty 设置的策略。
// 使用 OptRequireConfiguredTarget 时，未配置 OptBaseURL 或 OptCluster 会导致构造失败。
// 在 OptResty 中直接设置 Resty 的 BaseURL 或 HostURL 会导致构造失败。
// 构造后不得修改这两个字段。通过 OptResty 注册的前置回调执行后，
// 客户端在拼接 URL 前检查基地址，发现改动时返回错误，不发送请求。
// 每次 HTTP 尝试默认限时 60 秒，包含读取响应体的时间。
// 大文件下载或长流可在 OptResty 中调长超时，或用 SetTimeout(0) 关闭客户端级上限，
// 改由请求 context 设置截止时间。
// 使用 SetDoNotParseResponse(true) 时，调用方须检查读取错误，及时关闭 resp.RawBody()，
// 并在关闭前保持请求 context 有效。
// 连接池示例数值应按下游负载调整，所有上限按该客户端的 Transport 分别计算。
// 默认客户端通过 TLS 协商 HTTP/2 或 HTTP/1.1，明文 HTTP 默认使用 HTTP/1.1。
// MaxConnsPerHost 限制每个目标的物理连接总数。设为 1 时，HTTP/1.1 请求依次使用连接，
// HTTP/2 可在同一连接上并发处理多个请求。等待可用连接受请求 context 和客户端超时约束。
// 空闲连接上限仅约束空闲连接，空闲超时按每条连接单独计时。
// 普通模式只发起一次调用。所有模式均禁止配置 Resty 重试次数、等待、条件、
// 回调和读取器重置。通过 OptResty 配置时，New、NewNamed 和 NewDefault 均返回错误。
// 重试配置仅在构造时校验。不得替换内部重试条件或向单次请求追加重试条件。
// Go 标准库 Transport 仍可能按其自身规则安全重发请求。
//
// 在请求处理函数中按接口设置截止时间。下面的函数需要导入 context、fmt、time 和
// github.com/bpcoder16/pixiu/infra/httpcall：
//
//	func createItem(ctx context.Context, client *httpcall.Client, sku string) error {
//	    reqCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
//	    defer cancel()
//	    resp, err := client.Request(reqCtx).
//	        SetHeader("Content-Type", "application/json").
//	        SetBody(map[string]string{"sku": sku}).
//	        Post("/items")
//	    if err != nil {
//	        return err
//	    }
//	    if !resp.IsSuccess() {
//	        return fmt.Errorf("inventory: HTTP %d", resp.StatusCode())
//	    }
//	    return nil
//	}
//
// # 通过 Named 调用多节点集群
//
// 启动时用 NewNamed 为每个下游登记一个客户端。业务每次调用 Named("orders")
// 都借用同一个客户端，共享连接池、轮询位置和节点健康状态。每次发送都用
// Request(ctx) 创建新请求，业务函数无需关闭客户端。
//
// 以下完整示例假设三个等价的订单服务节点都提供 GET /orders/{id} 和 GET /health。
// 将 BaseURLs 换成实际地址。查询成功时，服务返回 application/json 格式的订单。
//
//	package main
//
//	import (
//		"context"
//		"errors"
//		"fmt"
//		"log"
//		"time"
//
//		"github.com/bpcoder16/pixiu/infra/httpcall"
//		"github.com/bpcoder16/pixiu/lifecycle"
//		"github.com/go-resty/resty/v2"
//	)
//
//	func main() {
//		if err := run(); err != nil {
//			log.Fatal(err)
//		}
//	}
//
//	func run() (err error) {
//		var stack lifecycle.Stack
//		if err := stack.Register(httpcall.CloseAll); err != nil {
//			return err
//		}
//		defer func() {
//			err = errors.Join(err, stack.Close())
//		}()
//
//		_, err = httpcall.NewNamed("orders",
//			httpcall.OptCluster(httpcall.ClusterConfig{
//				BaseURLs: []string{
//					"http://127.0.0.1:8081",
//					"http://127.0.0.1:8082",
//					"http://127.0.0.1:8083",
//				},
//				CheckInterval: time.Minute,
//				CheckTimeout:  3 * time.Second,
//				HealthPath:    "/health",
//			}),
//			httpcall.OptResty(func(r *resty.Client) {
//				// 命名客户端也默认关闭 CookieJar，不自动保存响应中的 Cookie。
//				r.SetTimeout(time.Second) // 单次尝试的超时
//			}),
//		)
//		if err != nil {
//			return err
//		}
//
//		order, err := getOrder(context.Background(), "123")
//		if err != nil {
//			return err
//		}
//		fmt.Println(order.ID, order.Status)
//		return nil
//	}
//
//	type Order struct {
//		ID     string `json:"id"`
//		Status string `json:"status"`
//	}
//
//	func getOrder(ctx context.Context, id string) (Order, error) {
//		// 总超时覆盖两次尝试。服务端调用时传入当前请求的 context。
//		ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
//		defer cancel()
//
//		var order Order
//		resp, err := httpcall.Named("orders").
//			Request(ctx).
//			SetPathParam("id", id).
//			SetResult(&order).
//			Get("/orders/{id}")
//		if err != nil {
//			return Order{}, err
//		}
//		if !resp.IsSuccess() {
//			return Order{}, fmt.Errorf("orders: HTTP %d", resp.StatusCode())
//		}
//		return order, nil
//	}
//
// 假设三个节点初始都可用且没有并发请求。第一次查询若依次收到 8081 的 503 和
// 8082 的 504，本次调用返回最后一次响应，getOrder 返回 HTTP 504 错误。
// 下一次查询从 8083 开始，8081 和 8082 仍然参与轮询。
//
// # 客户端所有权与关闭
//
// 启动时串行调用 NewNamed 或 NewDefault，名称不能为空或全为空白。
// 基地址或集群配置错误时，New、NewNamed 和 NewDefault 均返回错误。
// 只有 NewDefault 设置默认实例，Default() 与 Named(name) 借用同一实例。
// 未登记或 CloseAll 开始后查询会 panic。构造失败可重试，关闭后不能重新登记。
// 宿主只需登记一次 CloseAll。常驻服务应先停收并排空业务请求，再关闭资源栈。
// New 创建的独立客户端不受 CloseAll 管理，由创建者调用 Close。
//
// # 多节点轮询与故障恢复
//
// 集群请求使用相对路径。多节点集群中，节点域名不存在、连接故障、传输超时和响应体读取意外中断会摘除节点。
// HTTP/2 流错误中，仅 INTERNAL_ERROR 按传输故障处理，其他错误码不触发摘除或切换。
// 收到 HTTP 502、503、504 时，仅当 err == nil 才允许换节点重试。
// 若同时发生响应处理错误，原样返回响应和错误。两种情况均不摘除节点。
// 没有其他可用节点时保留最后一次结果。
// 多节点默认在符合切换条件时立即换到另一个可用节点，最多切换一次。第二次失败直接返回，仍登记传输故障。
// 标准 *http.Transport 设置 MaxConnsPerHost 后，等待池内连接超时可换节点，但不摘除原节点。
// 单节点集群不切换、不摘除节点，不重置黑名单，也不启动后台探测。
// 单节点集群不进入 Resty 重试流程，也不产生该流程的诊断日志，调用结果日志不变。
// 多节点集群默认每 60 秒探测已摘除节点。HealthPath 为空时，TCP 探测直连节点的 host:port，
// 不使用 Transport.Proxy 或自定义 DialContext。
// 依赖这些配置时应设置 HealthPath，探测将共用业务 Transport 发起 HTTP GET，仅 2xx 视为恢复。
// 最后一个节点被摘除时立即清空黑名单，每次请求仍会跳过已尝试的节点。
// 多节点设置 DisableRetry 后，所有请求只尝试一次，仍轮询、登记故障并探测已摘除的节点。
// 同一客户端的所有 HTTP 方法共用这项配置。无法保证幂等的写入可使用独立客户端。
//
//	writer, err := httpcall.New("orders-write", httpcall.OptCluster(httpcall.ClusterConfig{
//		BaseURLs:     urls,
//		DisableRetry: true,
//	}))
//	if err != nil {
//		return err
//	}
//	defer writer.Close()
//	resp, err := writer.Request(ctx).SetBody(order).Post("/orders")
//
// 空请求体允许切换节点。流式请求体和 multipart 只发送一次。
// 发送流式请求前请勿对同一请求调用 GenerateCurlCommand()。
// Resty 预处理可能提前消费请求体，导致集群无法识别原始流并在故障时重放请求。
// 切换节点时，客户端关闭被丢弃的响应体。最终返回的流式响应体由调用方关闭。
// OnResponseLog 仅用于记录日志。请在回调内处理日志写入错误，避免直接返回或包装
// io.ErrUnexpectedEOF、超时等传输类错误。否则可能误摘除节点或重放请求，尤其是流式响应。
// OnResponseLog 返回错误或 SetOutput 创建文件失败时，若原始响应体仍未关闭，也由调用方关闭。
// 业务 OnAfterResponse 回调返回错误时不重试。
// 标准 JSON/XML 解码错误不会摘除节点。自定义解码器对空响应返回传输类错误时，可能触发摘除和重试。
// 不要在单次请求上追加 Resty 重试条件。
// 多次尝试的总耗时由请求 context 限制。
//
// # 请求与日志
//
// Request(ctx) 返回 Resty 请求，也可直接调用 Get、Put、Patch、Delete 等方法。
// 仅复用 Client；每次调用必须创建新 Request，每个 Request 只执行一次，
// 不得重复或并发执行，也不应改写 Attempt；同次执行内的节点切换由 httpcall 管理。
// HTTP 4xx/5xx 遵循 Resty 语义，不自动返回 Go error，业务应检查响应状态。
// 用 SetBody 传入 io.Reader 时，Resty 可能在发送前将整个请求体读入内存。
// 客户端超时和 context 取消不保证中断阻塞的 Read，调用方须确保数据源能及时停止读取并释放资源。
// 请勿用 GenerateCurlCommand() 预检请求。正常发送时，地址校验或前置回调失败会返回错误。
// Resty v2.17.2 预生成 curl 时会忽略这些错误，若 RawRequest 尚未构造则可能 panic。
// 集群换节点沿用 Resty 原生行为。v2.17.2 可能复用请求级或客户端级 SetError 目标，
// 最终错误对象可能保留前一次响应的字段，甚至纯文本 200 响应的 resp.Error() 也可能非 nil。
// 先处理 Go 错误，再按最终 HTTP 状态码判断结果。需要准确的 JSON 错误字段时，避免设置
// SetError，将最终 resp.Body() 解码到新声明的零值对象，并检查解码错误。
// 超时参数遵循 Resty 自身语义。OptResty 可在 New 时配置认证和传输器等底层参数；
// 使用 OptResty(nil) 时，New、NewNamed 和 NewDefault 均返回错误。配置回调的 panic 原样传播。
// Client.Resty() 已废弃，暂时保留。业务请求请通过 Client.Request(ctx) 创建。
// 请在构造时通过专用选项和 OptResty 完成配置，构造后不得修改底层客户端或追加事件回调。
// 后追加的前置回调会在基地址检查之后执行，此时改写地址可能绕过检查。
// 后追加的结果回调若 panic，可能使同一次调用产生两条结果日志。
// OnBeforeRequest 回调如需设置 context，每次都必须从当前 req.Context() 派生。
// 直接换回原始 context 或使用 context.Background() 可能丢失取消信号、计时起点和集群路由状态。
// 公共认证和请求头可在 OptResty 中通过 SetAuthToken、SetHeader 设置；
// 仅针对单次调用的值应设置在 Request(ctx) 返回的请求上。
// 并发复用客户端时请勿使用 Resty 的 Client.SetDigestAuth 或 Request.SetDigestAuth，
// 两者都会改写共享的 Transport，可能引发数据竞争。
// 即使串行复用客户端，也应避免使用 Request.SetDigestAuth，以免后续请求沿用该凭据。
// 默认关闭 CookieJar 不影响客户端或请求显式设置的 Cookie。不同 context 不隔离共享的 Jar，
// 多用户共用客户端时请在各自的 Request(ctx) 上设置用户 Cookie。
// OptPropagateLogID 默认关闭；开启后从 context 的 meta 读取已有 logId，
// 经 TraceHeader（PIXIU-Log-Id）传给下游，与 ginx 的入口约定一致。
// 判断是否补充 logId 时忽略键名大小写，请求或客户端显式设置的同名 Header（含空值）优先。
// 两处请统一用 SetHeader 或 Header.Set，直接写入大小写不同的同名键可能导致多个值同时发出。
// 不生成 ID 或改写调用方的日志作用域，重试沿用请求 Header。
// 请求 context 可设置更短的截止时间，但不能放宽单次尝试的上限。
// 集群切换时，整次调用可能超过单次尝试上限。需要总截止时间时为请求 context 设置超时。
// 每次调用通过 logit 记录统一的 downstream_type、downstream_duration_ms、
// downstream_id 和 downstream_details。details 固定包含 method、attempt、url、status、response_proto、err。
// response_proto 取最后一次尝试的实际响应协议（如 HTTP/1.1、HTTP/2.0），该次未收到响应时为空字符串。
// 缺值时字符串为 ""、数字为 0；attempt 为实际尝试次数。
// 默认摘要 URL 仅含协议、主机和路径；无法解析或为不透明 URI 时留空。err 仅给出错误类别。
// 显式开启详情时保留完整初始 URL 和错误原文。
// URL 优先取已构造的 RawRequest.URL，否则取 req.URL。集群结果记录最后一次尝试的地址，
// attempted_nodes 按顺序记录节点，节点状态变更单独记录日志。
// OptLogRequests 默认开启；设为 false 时不输出上述 HttpCall 结果日志，
// OptLogDetails 此时也不输出详细内容，Resty 自身的 stderr 诊断仍会保留。
// ctx 已调用 logit.WithStart 时，每次 Execute 以 HttpCall_<name> 为前缀自动编号记录下游耗时，
// 即使关闭结果日志也不受影响，供业务调用 logit.InfoDuration 汇总；未调用 WithStart 时跳过。
// 首次尝试写入独立起点，包含业务前置回调和集群切换，继承 context 的新请求独立计时。
// 创建请求和预生成 curl 不启动计时；执行前被拒绝的无效请求或 SRV 解析错误记零耗时。
// 计时信息不引用 Request，集群模式另在请求 context 中记录本次节点选择。
// OptLogDetails 默认关闭；开启后还会记录双方 Header、可读取的 Body、最终 URL、
// 响应状态文本和 Content-Length。不会读取业务接管的响应流；缺值用
// 空对象、空字符串或 0，未知的 Content-Length 保留 -1。详细内容不脱敏或截断，
// 可能包含凭据和大量数据，应保护日志存储与收集链路。
// 没有本轮响应的准备失败或 panic 使用当前请求 Header，不记录旧 RawRequest 的 Header 和 Body。
// 已有的 logit context 字段会随日志输出。
// 需要按请求分流结果日志时，可先用 logit.WithLoggerName(ctx, name) 设置请求 context；
// 非空名字使用已注册的命名 Logger，未注册或没有名字时使用默认 Logger。
// Resty 自身的 Warnf/Errorf 另写入 stderr，带 httpcall、name 和级别，供进程日志收集器捕获；
// 重试期间可能产生多条诊断记录。Debugf 不输出；诊断信息不作脱敏。
package httpcall
