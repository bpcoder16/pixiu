package httpcall

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/bpcoder16/pixiu/logit"
	"github.com/go-resty/resty/v2"
)

// ClusterConfig 配置一组可互换的 HTTP 下游节点。
type ClusterConfig struct {
	// BaseURLs 为 HTTP(S) 基地址，可带路径前缀，每个主机和端口只配置一次。
	BaseURLs []string
	// MaxAttempts 限制所有 HTTP 方法每次请求尝试的不同节点数。
	// 包括首次尝试，0 表示默认 2，实际不超过节点数。
	// 无法保证业务幂等时设为 1，故障节点仍会被摘除。
	MaxAttempts int
	// CheckInterval 是已摘除节点的探测周期，默认 60 秒。
	CheckInterval time.Duration
	// CheckTimeout 是单次探测超时，默认 3 秒。
	CheckTimeout time.Duration
	// HealthPath 为空时探测 TCP，否则从主机根路径发起 HTTP GET。
	HealthPath string
}

// OptCluster 启用请求级轮询。集群接管 Resty 重试和重定向，使用相对路径发送请求。
// 配置无效或重复配置会在 New 时 panic。应用退出时需调用 Client.Close。
func OptCluster(cfg ClusterConfig) Option {
	return func(c *Client) {
		if c.cluster != nil {
			panic("httpcall: duplicate cluster")
		}
		c.cluster = newCluster(c.name, cfg)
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

func newCluster(name string, cfg ClusterConfig) *cluster {
	if len(cfg.BaseURLs) == 0 || cfg.MaxAttempts < 0 ||
		cfg.CheckInterval < 0 || cfg.CheckTimeout < 0 {
		panic("httpcall: invalid cluster configuration")
	}
	if cfg.MaxAttempts == 0 {
		cfg.MaxAttempts = 2
	}
	cfg.MaxAttempts = min(cfg.MaxAttempts, len(cfg.BaseURLs))
	if cfg.CheckInterval == 0 {
		cfg.CheckInterval = time.Minute
	}
	if cfg.CheckTimeout == 0 {
		cfg.CheckTimeout = 3 * time.Second
	}
	if path := cfg.HealthPath; path != "" {
		if _, err := url.ParseRequestURI(path); err != nil || !strings.HasPrefix(path, "/") ||
			strings.HasPrefix(path, "//") || strings.Contains(path, "#") {
			panic("httpcall: invalid cluster health path")
		}
	}
	c := &cluster{
		name: name,
		cfg:  cfg,
	}
	seen := make(map[string]bool, len(cfg.BaseURLs))
	for _, address := range cfg.BaseURLs {
		node := parseClusterNode(address)
		if seen[node.address] {
			panic("httpcall: duplicate cluster node")
		}
		seen[node.address] = true
		c.nodes = append(c.nodes, node)
	}
	return c
}

// 地址规范化用于去重和 TCP 探测，业务请求保留原始主机和路径前缀。
func parseClusterNode(address string) *clusterNode {
	base, err := url.Parse(address)
	if err != nil || (base.Scheme != "http" && base.Scheme != "https") ||
		base.Hostname() == "" || base.User != nil || strings.ContainsAny(address, "?#") || strings.HasSuffix(base.Host, ":") {
		panic("httpcall: invalid cluster base URL")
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
		panic("httpcall: invalid cluster port")
	}
	host := strings.ToLower(base.Hostname())
	if ip := net.ParseIP(host); ip != nil {
		host = ip.String()
	}
	return &clusterNode{
		base:    base,
		address: net.JoinHostPort(host, strconv.FormatUint(number, 10)),
		prefix:  strings.TrimRight(base.String(), "/") + "/",
	}
}

func stopRedirect(*http.Request, []*http.Request) error {
	return http.ErrUseLastResponse
}

func (c *cluster) start(r *resty.Client) {
	// Resty 重试次数为 0 时跳过条件回调，至少设为 1 才能登记节点故障。
	r.SetRetryCount(max(1, c.cfg.MaxAttempts-1))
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
func (c *cluster) pick(attempted []*clusterNode) (*clusterNode, uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for range c.nodes {
		node := c.nodes[c.next]
		c.next = (c.next + 1) % len(c.nodes)
		if !node.down && !slices.Contains(attempted, node) {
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

// 每次执行单独记录访问历史，黑名单重置不影响本次请求的预算。
type requestRoute struct {
	version      uint64
	attempted    []*clusterNode
	retry        bool
	stream       bool
	responseRead bool
}

func (c *cluster) route(_ *resty.Client, req *resty.Request) error {
	if req.Attempt == 0 {
		return nil
	}
	if err := req.Context().Err(); err != nil {
		return err
	}
	target, err := url.Parse(req.URL)
	if err != nil || target.IsAbs() || target.Host != "" || req.SRV != nil {
		return errors.New("httpcall: cluster requires a relative request URL")
	}
	var state *requestRoute
	started := req.Time
	if req.Attempt == 1 {
		state = &requestRoute{
			attempted: make([]*clusterNode, 0, c.cfg.MaxAttempts),
		}
	} else {
		// 上次实际发送的请求保留了本次调用的状态，即使业务回调替换了 context。
		if req.RawRequest != nil {
			prev := req.RawRequest.Context()
			state, _ = prev.Value(routeKey{}).(*requestRoute)
			started, _ = prev.Value(startKey{}).(time.Time)
		}
		if state == nil || !state.retry || req.Attempt > c.cfg.MaxAttempts {
			return errors.New("httpcall: cluster retry not permitted")
		}
	}
	ctx := req.Context()
	if ctx.Value(startKey{}) != started {
		ctx = context.WithValue(ctx, startKey{}, started)
	}
	if ctx.Value(routeKey{}) != state {
		ctx = context.WithValue(ctx, routeKey{}, state)
	}
	req.SetContext(ctx)
	// Resty 设置 Content-Length 时可能读完并清空 Body，须在此之前辨别流。
	_, reader := req.Body.(io.Reader)
	state.stream = reader && req.Body != http.NoBody
	state.retry = false
	state.responseRead = false
	node, version := c.pick(state.attempted)
	if node == nil {
		return errors.New("httpcall: no other available cluster node")
	}
	state.version = version
	state.attempted = append(state.attempted, node)
	// 后续构造失败时，日志应使用本轮选址，不能回退到上次请求或 curl 的地址。
	req.RawRequest = nil
	req.URL = node.prefix + strings.TrimPrefix(req.URL, "/")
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
	if state == nil || len(state.attempted) == 0 || !nodeFailure(resp, err, state.responseRead) {
		return false
	}
	// 故障始终登记，即使本次请求不能重放。
	c.fail(req.Context(), state.attempted[len(state.attempted)-1], state.version)
	// 网关状态仍触发摘除，但不能用下次响应覆盖业务回调返回的错误。
	if (state.responseRead && err != nil) || req.Attempt >= c.cfg.MaxAttempts || state.stream ||
		strings.HasPrefix(strings.ToLower(req.Header.Get("Content-Type")), "multipart/") {
		return false
	}
	if resp.RawResponse != nil {
		_ = resp.RawResponse.Body.Close()
	}
	state.retry = true
	return true
}

func nodeFailure(resp *resty.Response, err error, responseRead bool) bool {
	status := resp.StatusCode()
	switch status {
	case http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		return true
	}
	// Resty 完整读取后才设置 Size，内置解码先于业务响应回调执行。
	if status >= 400 || err == nil || responseRead || resp.Size() > 0 || errors.Is(err, context.Canceled) {
		return false
	}
	if networkErr, ok := errors.AsType[net.Error](err); ok && networkErr.Timeout() {
		return true
	}
	if errors.Is(err, io.ErrUnexpectedEOF) || (status == 0 && errors.Is(err, io.EOF)) {
		return true
	}
	return errors.Is(err, syscall.ECONNREFUSED) || errors.Is(err, syscall.ECONNRESET) ||
		errors.Is(err, syscall.EHOSTUNREACH) || errors.Is(err, syscall.ENETUNREACH) ||
		errors.Is(err, syscall.EPIPE)
}
