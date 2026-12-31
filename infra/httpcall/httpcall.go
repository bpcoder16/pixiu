package httpcall

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/go-resty/resty/v2"
)

// TraceHeader 是与 HTTP 服务入口约定一致的链路 ID 请求头。
const TraceHeader = "PIXIU-Log-Id"

// Client 是可并发复用的 HTTP 下游客户端。Resty 配置应在启动期完成，每次调用都要通过 Request 创建新请求。
type Client struct {
	name           string        // 下游实例名，用于标识调用日志。
	durationPrefix string        // 请求耗时汇总的字段前缀，格式为 HttpCall_<实例名>。
	resty          *resty.Client // 同一实例的请求共享底层客户端和连接池。
	baseURL        string        // 普通模式的基地址，构造完成后用于检查 Resty 地址是否被改写。
	baseHost       string        // 普通模式下基地址的主机和端口，供发送前核对。
	requireTarget  bool          // 为 true 时，构造客户端必须指定基地址或集群。
	logRequests    bool          // 控制调用结果日志，关闭后仍统计耗时。
	logDetails     bool          // 在结果日志中包含完整 URL、请求和响应头及可读取的正文。
	propagateLogID bool          // 仅在请求和客户端均未指定链路头时透传上下文中的 LogID。
	cluster        *cluster      // 集群模式的选址、故障切换和健康探测状态，普通模式为 nil。
	configErr      error         // 组合 Option 只保留首次配置错误。
	closeOnce      sync.Once     // 确保重复 Close 时只执行一次资源清理。
}

// Option 配置下游客户端，创建后不应在运行期并发修改配置。
type Option func(*Client)

// OptRequireConfiguredTarget 要求构造时提供 OptBaseURL 或 OptCluster，适用于绑定下游的凭证。
func OptRequireConfiguredTarget() Option {
	return func(c *Client) { c.requireTarget = true }
}

// OptBaseURL 设置 HTTP(S) 基地址，可包含路径前缀，不能与 OptCluster 同用。
// 请求只接受相对路径，遇到重定向时直接返回原响应。
func OptBaseURL(address string) Option {
	return func(c *Client) {
		if c.configErr != nil {
			return
		}
		base, _, err := parseBaseURL(address)
		if err != nil {
			c.configErr = err
			return
		}
		c.baseURL = address
		c.baseHost = base.Host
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
	errRelativeTarget = errors.New("httpcall: baseURL or cluster requires a relative request URL")
	errRestyRetry     = errors.New("httpcall: custom Resty retry configuration is not supported")
	errRestyBaseURL   = errors.New("httpcall: configure the base URL only through OptBaseURL")
)

// Resty v2 在 BaseURL 为空时还会读取 HostURL。
func (c *Client) checkTarget(r *resty.Client, req *resty.Request) error {
	if r.BaseURL != c.baseURL || r.HostURL != c.baseURL {
		return errRestyBaseURL
	}
	if c.baseURL == "" && c.cluster == nil {
		target, err := url.Parse(req.URL)
		if err != nil || (target.Scheme != "http" && target.Scheme != "https") || target.Hostname() == "" {
			return errors.New("httpcall: expected an absolute HTTP or HTTPS URL")
		}
		return nil
	}
	if req.SRV != nil || strings.HasPrefix(req.URL, "//") {
		return errRelativeTarget
	}
	// 常用的单斜杠路径无需解析。其余路径在 Resty 展开参数前固定起点。
	if !strings.HasPrefix(req.URL, "/") {
		target, err := url.Parse(req.URL)
		if err != nil || target.IsAbs() || target.Host != "" {
			return errRelativeTarget
		}
		if c.baseURL != "" && req.URL != "" {
			req.URL = "/" + req.URL
		}
	}
	if c.baseURL != "" {
		return checkHost(r, req, c.baseHost)
	}
	return nil
}

// Resty 此时尚未合并请求头，校验时优先取请求级的非空 Host。
func checkHost(client *resty.Client, req *resty.Request, host string) error {
	value := req.Header.Get("Host")
	if value == "" {
		value = client.Header.Get("Host")
	}
	if value != "" && !strings.EqualFold(value, host) {
		return errors.New("httpcall: overriding the request host is not allowed")
	}
	return nil
}

// 构造时禁止自定义重试，集群在校验通过后再安装节点切换策略。
func validRetryConfig(r *resty.Client) bool {
	return r.RetryCount == 0 && len(r.RetryConditions) == 0 &&
		r.RetryWaitTime == 0 && r.RetryMaxWaitTime == 0 &&
		len(r.RetryHooks) == 0 && r.RetryAfter == nil && !r.RetryResetReaders
}

func stopRedirect(*http.Request, []*http.Request) error {
	return http.ErrUseLastResponse
}

// New 创建下游客户端。默认每次 HTTP 尝试最长 60 秒，只有集群模式可切换一次节点。
// 默认关闭 CookieJar。需要跨请求维持会话时，通过 OptResty 调用 SetCookieJar。
// 配置无效时返回错误。调用方回调的 panic 原样传播。
func New(name string, opts ...Option) (*Client, error) {
	c := &Client{
		name:           name,
		durationPrefix: downstreamHTTPMessage + "_" + name,
		resty: resty.New().
			SetCookieJar(nil).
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
	if !validRetryConfig(c.resty) {
		return nil, errRestyRetry
	}
	if c.requireTarget && c.baseURL == "" && c.cluster == nil {
		return nil, errors.New("httpcall: baseURL or cluster is required")
	}
	if c.baseURL != "" {
		if c.cluster != nil {
			return nil, errors.New("httpcall: baseURL and cluster cannot be configured together")
		}
		c.resty.SetBaseURL(c.baseURL)
		c.baseURL = c.resty.BaseURL // 保存 Resty 移除末尾斜杠后的值。
	}
	// net/http 跟随重定向时不会重新执行 Resty 的选址和签名回调。
	if c.baseURL != "" || c.cluster != nil {
		c.resty.GetClient().CheckRedirect = stopRedirect
	}
	// 在业务前置回调之后、Resty 拼接 URL 之前统一检查基地址和请求目标。
	c.resty.OnBeforeRequest(c.checkTarget)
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

// Resty 返回底层客户端。
//
// Deprecated: 请在构造时通过专用选项或 OptResty 配置客户端，通过 Request 创建请求。
// 构造完成后不得修改底层客户端的配置或追加回调。
func (c *Client) Resty() *resty.Client { return c.resty }

// Request 创建带调用方 context 的 Resty 请求。业务使用返回值的 Get/Post/Put 等方法。
// 每次调用必须创建新 Request；同一个 Request 不得重复或并发执行，集群模式最多换一次节点。
// 基地址被修改时，发送请求会返回错误。
func (c *Client) Request(ctx context.Context) *resty.Request {
	return c.resty.R().SetContext(ctx)
}
