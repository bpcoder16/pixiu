package httpcall

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/bpcoder16/pixiu/logit"
	"github.com/go-resty/resty/v2"
)

// ClusterConfig 配置一组可互换的 HTTP 下游节点。
type ClusterConfig struct {
	// BaseURLs 为 HTTP(S) 基地址，可带路径前缀，每个主机和端口只配置一次。
	BaseURLs []string
	// DisableRetry 禁止该客户端在同一次请求中换节点重试。单节点自动禁用。
	// 多节点仍会轮询、摘除故障节点并主动探测恢复。
	DisableRetry bool
	// CheckInterval 是已摘除节点的探测周期，默认 60 秒。
	CheckInterval time.Duration
	// CheckTimeout 是单次探测超时，默认 3 秒。
	CheckTimeout time.Duration
	// HealthPath 为空时探测 TCP，否则从主机根路径发起 HTTP GET。
	HealthPath string
}

// OptCluster 启用请求级轮询。集群接管 Resty 重试和重定向，使用相对路径发送请求。
// 配置无效或重复时返回错误。应用退出时需调用 Client.Close。
func OptCluster(cfg ClusterConfig) Option {
	return func(c *Client) {
		if c.configErr != nil {
			return
		}
		if c.cluster != nil {
			c.configErr = errors.New("httpcall: duplicate cluster")
			return
		}
		c.cluster, c.configErr = newCluster(c.name, cfg)
	}
}

type clusterNode struct {
	base    *url.URL
	address string
	prefix  string
	down    bool
	version uint64
}

type cluster struct {
	name    string
	cfg     ClusterConfig
	nodes   []*clusterNode
	cancel  context.CancelFunc
	monitor sync.WaitGroup

	// 游标、摘除计数和各节点的状态及版本由同一把锁保护。
	mu            sync.Mutex
	next          int
	excludedCount int
}

func newCluster(name string, cfg ClusterConfig) (*cluster, error) {
	if len(cfg.BaseURLs) == 0 || cfg.CheckInterval < 0 || cfg.CheckTimeout < 0 {
		return nil, errors.New("httpcall: invalid cluster configuration")
	}
	if len(cfg.BaseURLs) == 1 {
		cfg.DisableRetry = true
	}
	if cfg.CheckInterval == 0 {
		cfg.CheckInterval = time.Minute
	}
	if cfg.CheckTimeout == 0 {
		cfg.CheckTimeout = 3 * time.Second
	}
	if path := cfg.HealthPath; path != "" {
		if _, err := url.ParseRequestURI(path); err != nil || !strings.HasPrefix(path, "/") ||
			strings.HasPrefix(path, "//") || strings.Contains(path, "#") {
			return nil, errors.New("httpcall: invalid cluster health path")
		}
	}
	c := &cluster{
		name: name,
		cfg:  cfg,
	}
	seen := make(map[string]bool, len(cfg.BaseURLs))
	for _, address := range cfg.BaseURLs {
		base, port, err := parseBaseURL(address)
		if err != nil {
			return nil, err
		}
		node := newClusterNode(base, port)
		if seen[node.address] {
			return nil, errors.New("httpcall: duplicate cluster node")
		}
		seen[node.address] = true
		c.nodes = append(c.nodes, node)
	}
	return c, nil
}

func parseBaseURL(address string) (*url.URL, string, error) {
	base, err := url.Parse(address)
	if err != nil || (base.Scheme != "http" && base.Scheme != "https") ||
		base.Hostname() == "" || base.User != nil || strings.ContainsAny(address, "?#") || strings.HasSuffix(base.Host, ":") {
		return nil, "", errors.New("httpcall: invalid baseURL")
	}
	port := base.Port()
	if port == "" {
		port = "80"
		if base.Scheme == "https" {
			port = "443"
		}
	}
	number, err := strconv.ParseUint(port, 10, 16)
	if err != nil || number == 0 {
		return nil, "", errors.New("httpcall: invalid baseURL port")
	}
	return base, strconv.FormatUint(number, 10), nil
}

// 地址规范化用于去重和 TCP 探测，业务请求保留原始主机和路径前缀。
func newClusterNode(base *url.URL, port string) *clusterNode {
	host := strings.ToLower(base.Hostname())
	if ip := net.ParseIP(host); ip != nil {
		host = ip.String()
	}
	return &clusterNode{
		base:    base,
		address: net.JoinHostPort(host, port),
		prefix:  strings.TrimRight(base.String(), "/") + "/",
	}
}

func stopRedirect(*http.Request, []*http.Request) error {
	return http.ErrUseLastResponse
}

func (c *cluster) start(r *resty.Client) {
	// Resty 重试次数为 0 时跳过条件回调。即使禁用切换，也需要回调登记故障。
	r.SetRetryCount(1)
	r.RetryConditions = []resty.RetryConditionFunc{c.retry}
	r.OnBeforeRequest(c.route)
	client := r.GetClient()
	client.CheckRedirect = stopRedirect
	// 唯一节点被摘除时总会立即重置，没有需要定期探测的节点。
	if len(c.nodes) == 1 {
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	c.cancel = cancel
	transport := client.Transport
	c.monitor.Go(func() {
		c.runChecks(ctx, transport)
	})
}

// pick 最多扫描一圈，跳过已摘除节点和本次请求已尝试的节点。
func (c *cluster) pick(skip *clusterNode) (*clusterNode, uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for range c.nodes {
		node := c.nodes[c.next]
		c.next = (c.next + 1) % len(c.nodes)
		if !node.down && node != skip {
			return node, node.version
		}
	}
	return nil, 0
}

func (c *cluster) excluded(n *clusterNode) (uint64, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return n.version, n.down
}

// 清空黑名单时使所有在途结果失效，避免旧请求再次摘除刚恢复的节点。
func (c *cluster) fail(ctx context.Context, n *clusterNode, version uint64) {
	c.mu.Lock()
	if n.version != version || n.down {
		c.mu.Unlock()
		return
	}
	n.down = true
	n.version++
	c.excludedCount++
	reset := c.excludedCount == len(c.nodes)
	if reset {
		for _, node := range c.nodes {
			node.down = false
			node.version++
		}
		c.excludedCount = 0
	}
	c.mu.Unlock()
	logit.Warn(ctx, "HttpCall node excluded", logit.Str("downstream_id", c.name), logit.Str("node", n.base.Host))
	if reset {
		logit.Warn(ctx, "HttpCall cluster reset", logit.Str("downstream_id", c.name))
	}
}

func (c *cluster) reportProbe(n *clusterNode, version uint64, healthy bool) {
	c.mu.Lock()
	if !n.down || n.version != version {
		c.mu.Unlock()
		return
	}
	if healthy {
		n.down = false
		n.version++
		c.excludedCount--
	}
	c.mu.Unlock()
	ctx := context.Background()
	if healthy {
		logit.Info(ctx, "HttpCall node recovered", logit.Str("downstream_id", c.name), logit.Str("node", n.base.Host))
	} else {
		logit.Debug(ctx, "HttpCall probe failed", logit.Str("downstream_id", c.name), logit.Str("node", n.base.Host))
	}
}

type routeKey struct{}

// 每次执行最多切换一次。备用节点在真正进入第二次路由后才计入日志。
type requestRoute struct {
	version      uint64
	previous     *clusterNode
	current      *clusterNode
	next         *clusterNode
	stream       bool
	responseRead bool
	waiting      *atomic.Bool
}

func (c *cluster) route(client *resty.Client, req *resty.Request) error {
	if req.Attempt == 0 {
		return nil
	}
	if err := req.Context().Err(); err != nil {
		return err
	}
	// 常用的单斜杠路径直接拼接，完整 URL 交给 Resty 解析。
	if req.SRV != nil || strings.HasPrefix(req.URL, "//") {
		return errors.New("httpcall: cluster requires a relative request URL")
	}
	if !strings.HasPrefix(req.URL, "/") {
		target, err := url.Parse(req.URL)
		if err != nil || target.IsAbs() || target.Host != "" {
			return errors.New("httpcall: cluster requires a relative request URL")
		}
	}
	var state *requestRoute
	if req.Attempt == 1 {
		state = &requestRoute{}
		state.current, state.version = c.pick(nil)
		req.SetContext(context.WithValue(req.Context(), routeKey{}, state))
	} else {
		state, _ = req.Context().Value(routeKey{}).(*requestRoute)
		if state == nil || state.next == nil || req.Attempt != 2 {
			return errors.New("httpcall: cluster retry not permitted")
		}
		state.previous, state.current, state.next = state.current, state.next, nil
	}
	// Resty 设置 Content-Length 时可能读完并清空 Body，须在此之前辨别流。
	_, reader := req.Body.(io.Reader)
	state.stream = reader && req.Body != http.NoBody
	state.responseRead = false
	// 后续构造失败时，日志应使用本轮选址，不能回退到上次请求或 curl 的地址。
	req.RawRequest = nil
	req.URL = state.current.prefix + strings.TrimPrefix(req.URL, "/")
	if tr, ok := client.GetClient().Transport.(*http.Transport); ok && tr.MaxConnsPerHost > 0 {
		// 拨号回调可能晚于本次尝试结束，每次使用独立标记，避免影响下一节点。
		var waiting atomic.Bool
		state.waiting = &waiting
		req.SetContext(httptrace.WithClientTrace(req.Context(), &httptrace.ClientTrace{
			GetConn:      func(string) { waiting.Store(true) },
			DNSStart:     func(httptrace.DNSStartInfo) { waiting.Store(false) },
			ConnectStart: func(string, string) { waiting.Store(false) },
			GotConn:      func(httptrace.GotConnInfo) { waiting.Store(false) },
		}))
	}
	return nil
}

func (c *Client) onResponseRead(_ *resty.Client, resp *resty.Response) error {
	if c.cluster != nil {
		if state, ok := resp.Request.Context().Value(routeKey{}).(*requestRoute); ok {
			state.responseRead = true
		}
	}
	return nil
}

func (c *cluster) retry(resp *resty.Response, err error) bool {
	if resp == nil || resp.Request.Context().Err() != nil {
		return false
	}
	req := resp.Request
	state, _ := req.Context().Value(routeKey{}).(*requestRoute)
	if state == nil || (state.responseRead && err != nil) {
		return false
	}
	switch resp.StatusCode() {
	case http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		// 网关错误可能只影响一个接口，允许切换但保留节点。
	default:
		if !retryableTransportError(resp, err) {
			return false
		}
		// 本地排队超时不能归因于节点。真实传输故障即使禁止重试也要登记。
		poolTimeout := state.waiting != nil && state.waiting.Load() &&
			resp.RawResponse == nil && errors.Is(err, context.DeadlineExceeded)
		if !poolTimeout {
			c.fail(req.Context(), state.current, state.version)
		}
	}
	if c.cfg.DisableRetry || req.Attempt != 1 || state.stream ||
		strings.HasPrefix(strings.ToLower(req.Header.Get("Content-Type")), "multipart/") {
		return false
	}
	// 在决定重试时一次选定下一节点。没有候选时保留原始响应及其响应流。
	state.next, state.version = c.pick(state.current)
	if state.next == nil {
		return false
	}
	// 普通响应即使读取失败也由 Resty 关闭，只有未解析的流式响应需要在切换前关闭。
	if err == nil && !state.responseRead && resp.RawResponse != nil {
		_ = resp.RawResponse.Body.Close()
	}
	return true
}

func retryableTransportError(resp *resty.Response, err error) bool {
	status := resp.StatusCode()
	// Resty 完整读取后才设置 Size，内置解码先于业务响应回调执行。
	if status >= 400 || err == nil || resp.Size() > 0 || errors.Is(err, context.Canceled) {
		return false
	}
	if networkErr, ok := errors.AsType[net.Error](err); ok && networkErr.Timeout() {
		return true
	}
	if dnsErr, ok := errors.AsType[*net.DNSError](err); ok && dnsErr.IsNotFound {
		// 代理域名解析失败不能归因于下游节点。
		return strings.EqualFold(dnsErr.Name, resp.Request.RawRequest.URL.Hostname())
	}
	if errors.Is(err, io.ErrUnexpectedEOF) || (status == 0 && errors.Is(err, io.EOF)) {
		return true
	}
	return errors.Is(err, syscall.ECONNREFUSED) || errors.Is(err, syscall.ECONNRESET) ||
		errors.Is(err, syscall.EHOSTUNREACH) || errors.Is(err, syscall.ENETUNREACH) ||
		errors.Is(err, syscall.EPIPE)
}
