package httpcall

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/go-resty/resty/v2"
)

// TraceHeader 是与 HTTP 服务入口约定一致的链路 ID 请求头。
const TraceHeader = "PIXIU-Log-Id"

// Client 是可复用的 HTTP 下游客户端。运行期可以并发发请求，Resty 配置应在启动期完成。
type Client struct {
	name           string
	durationPrefix string
	resty          *resty.Client
	baseURL        string
	logRequests    bool
	logDetails     bool
	propagateLogID bool
	cluster        *cluster
	configErr      error // 组合 Option 只保留首次配置错误。
	closeOnce      sync.Once
}

// Option 配置下游客户端，创建后不应在运行期并发修改配置。
type Option func(*Client)

// OptBaseURL 设置普通客户端的 HTTP(S) 基地址，可包含路径前缀，不能与 OptCluster 同用。
func OptBaseURL(address string) Option {
	return func(c *Client) {
		if c.configErr != nil {
			return
		}
		if _, _, err := parseBaseURL(address); err != nil {
			c.configErr = err
			return
		}
		c.baseURL = address
	}
}

// OptResty 在构造时配置底层 Resty 客户端。nil 回调导致构造失败，回调自身的 panic 原样传播。
func OptResty(configure func(*resty.Client)) Option {
	return func(c *Client) {
		if c.configErr != nil {
			return
		}
		if configure == nil {
			c.configErr = errors.New("httpcall: nil resty configure")
			return
		}
		configure(c.resty)
		// 组合 Option 可能继续执行其他回调，须在地址被清空前记录错误。
		if c.configErr == nil && (c.resty.BaseURL != "" || c.resty.HostURL != "") {
			c.configErr = errRestyBaseURL
		}
	}
}

// OptLogDetails 控制是否记录请求和响应的详细信息，默认关闭。
// 开启后会记录原始 Header 和可读取的 Body，不脱敏或截断。
func OptLogDetails(enabled bool) Option {
	return func(c *Client) { c.logDetails = enabled }
}

// OptLogRequests 控制是否输出每次调用的 HttpCall 结果日志，默认开启。
// 关闭时仍记录请求级耗时，Resty 自身的 stderr 诊断不受影响。
func OptLogRequests(enabled bool) Option {
	return func(c *Client) { c.logRequests = enabled }
}

// OptPropagateLogID 控制是否经 TraceHeader 传递 context 中已有的 logId，默认关闭。
// 请求或客户端已显式设置的同名 Header（含空值）优先；没有 logId 时不生成。
func OptPropagateLogID(enabled bool) Option {
	return func(c *Client) { c.propagateLogID = enabled }
}

var (
	errRestyRetry   = errors.New("httpcall: custom Resty retry configuration is not supported")
	errRestyBaseURL = errors.New("httpcall: configure the base URL only through OptBaseURL")
)

// Resty v2 在 BaseURL 为空时还会读取 HostURL。
func (c *Client) checkBaseURL(r *resty.Client, _ *resty.Request) error {
	if r.BaseURL != c.baseURL || r.HostURL != c.baseURL {
		return errRestyBaseURL
	}
	return nil
}

// 普通模式不重试，集群模式由内部设置一次切换和一个判定条件。
func validRetryConfig(r *resty.Client, switches int) bool {
	return r.RetryCount == switches && len(r.RetryConditions) == switches &&
		r.RetryWaitTime == 0 && r.RetryMaxWaitTime == 0 &&
		len(r.RetryHooks) == 0 && r.RetryAfter == nil && !r.RetryResetReaders
}

// New 创建下游客户端。默认每次 HTTP 尝试最长 60 秒，只有集群模式可切换一次节点。
// 配置无效时返回错误。调用方回调的 panic 原样传播。
func New(name string, opts ...Option) (*Client, error) {
	c := &Client{
		name:           name,
		durationPrefix: downstreamHTTPMessage + "_" + name,
		resty: resty.New().
			SetTimeout(time.Minute).
			SetRetryWaitTime(0).
			SetRetryMaxWaitTime(0).
			SetLogger(restyStderrLogger{name: name}),
		logRequests: true,
	}
	// 先启动计时，覆盖 OptResty 注册的前置回调及其错误或 panic 路径。
	c.resty.OnBeforeRequest(c.onBeforeRequest)
	// 先于业务响应回调标记读取完成，避免将回调错误误判为传输故障。
	c.resty.OnAfterResponse(c.onResponseRead)
	for _, opt := range opts {
		if opt != nil {
			opt(c)
			if c.configErr != nil {
				return nil, c.configErr
			}
			// 先收集选项，最后统一写入基地址，避免选项顺序掩盖直接设置。
			if c.resty.BaseURL != "" || c.resty.HostURL != "" {
				return nil, errRestyBaseURL
			}
		}
	}
	if !validRetryConfig(c.resty, 0) {
		return nil, errRestyRetry
	}
	if c.baseURL != "" {
		if c.cluster != nil {
			return nil, errors.New("httpcall: baseURL and cluster cannot be configured together")
		}
		c.resty.SetBaseURL(c.baseURL)
		c.baseURL = c.resty.BaseURL // 保存 Resty 移除末尾斜杠后的值。
	}
	// 在业务前置回调之后、Resty 拼接 URL 之前统一检查基地址。
	c.resty.OnBeforeRequest(c.checkBaseURL)
	if c.cluster != nil {
		c.cluster.start(c.resty)
	}
	c.resty.OnSuccess(c.logSuccess)
	c.resty.OnError(c.logError)
	c.resty.OnInvalid(c.logError)
	c.resty.OnPanic(c.logError)
	return c, nil
}

// Close 在业务请求排空后停止健康探测并释放空闲连接，可以重复调用。
func (c *Client) Close() error {
	c.closeOnce.Do(func() {
		if c.cluster != nil && c.cluster.cancel != nil {
			c.cluster.cancel()
			c.cluster.monitor.Wait()
		}
		c.resty.GetClient().CloseIdleConnections()
	})
	return nil
}

// Resty 返回底层客户端。自定义事件回调必须通过 OptResty 注册。
// 构造后不得修改基地址或追加回调。后追加的回调可能绕过基地址检查或导致重复日志。
func (c *Client) Resty() *resty.Client { return c.resty }

// Request 创建带调用方 context 的 Resty 请求。业务使用返回值的 Get/Post/Put 等方法。
// 每次调用必须创建新 Request；同一个 Request 不得重复或并发执行，集群模式最多换一次节点。
// 检测到自定义 Resty 重试配置时会 panic。基地址被修改时，发送请求会返回错误。
func (c *Client) Request(ctx context.Context) *resty.Request {
	// Resty 在执行前置回调前已读取重试配置，必须在创建请求时检查。
	switches := 0
	if c.cluster != nil {
		switches = 1
	}
	if !validRetryConfig(c.resty, switches) {
		panic(errRestyRetry)
	}
	return c.resty.R().SetContext(ctx)
}
