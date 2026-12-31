package httpcall_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"testing/iotest"
	"testing/synctest"
	"time"

	"github.com/bpcoder16/pixiu/infra/httpcall"
	"github.com/bpcoder16/pixiu/logit"
	"github.com/go-resty/resty/v2"
	"golang.org/x/net/http2"
)

// 按服务端实际收到请求的顺序记录节点，避免把客户端选址误当成实际发送。
type clusterHits struct {
	mu    sync.Mutex
	nodes strings.Builder
}

func (h *clusterHits) node(t *testing.T, name string, status int) string {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h.mu.Lock()
		h.nodes.WriteString(name)
		h.mu.Unlock()
		if r.URL.RequestURI() != "/items?q=test" {
			t.Errorf("节点 %s 的请求路径或参数丢失: %q", name, r.URL.RequestURI())
		}
		if r.Method == http.MethodPost {
			body, err := io.ReadAll(r.Body)
			if err != nil || string(body) != "order-1" {
				t.Errorf("节点 %s 的请求体错误: %q, %v", name, body, err)
			}
		}
		w.WriteHeader(status)
	}))
	t.Cleanup(server.Close)
	return server.URL
}

func (h *clusterHits) take() string {
	h.mu.Lock()
	defer h.mu.Unlock()
	nodes := h.nodes.String()
	h.nodes.Reset()
	return nodes
}

func newClusterClient(t *testing.T, cfg httpcall.ClusterConfig) *httpcall.Client {
	t.Helper()
	cfg.CheckInterval = time.Hour
	client := newTestClient(t, "orders", httpcall.OptLogRequests(false), httpcall.OptCluster(cfg))
	t.Cleanup(func() {
		if err := client.Close(); err != nil {
			t.Error(err)
		}
	})
	return client
}

func TestClusterRequestRouting(t *testing.T) {
	for _, tc := range []struct {
		name     string
		statuses []int
		want     []string
	}{
		{"正常轮询", []int{200, 200, 200}, []string{"A", "B", "C", "A"}},
		{"网关错误后继续轮询", []int{502, 200, 200}, []string{"AB", "C", "AB", "C"}},
		{"第二次失败留待下次请求", []int{503, 504, 200}, []string{"AB", "C", "AB"}},
		{"网关错误保留全部节点", []int{502, 503, 504}, []string{"AB", "CA", "BC", "AB"}},
		{"单节点不重复", []int{503}, []string{"A", "A"}},
		{"业务响应保持轮询", []int{404, 429, 500}, []string{"A", "B", "C", "A", "B", "C"}},
		{"四节点仍只切换一次", []int{502, 503, 504, 200}, []string{"AB", "CD"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var hits clusterHits
			var urls []string
			for i, status := range tc.statuses {
				urls = append(urls, hits.node(t, string(rune('A'+i)), status))
			}
			client := newClusterClient(t, httpcall.ClusterConfig{
				BaseURLs: urls,
			})
			for i, want := range tc.want {
				resp, err := client.Request(t.Context()).Get("/items?q=test")
				if err != nil {
					t.Fatalf("第 %d 次请求错误: %v", i+1, err)
				}
				if got := hits.take(); got != want {
					t.Fatalf("第 %d 次请求访问 %s，期望 %s", i+1, got, want)
				}
				if expected := tc.statuses[want[len(want)-1]-'A']; resp.StatusCode() != expected {
					t.Fatalf("未返回最后一个节点的状态码: got=%d want=%d", resp.StatusCode(), expected)
				}
			}
		})
	}
}

func TestClusterSecondTransportFailureStops(t *testing.T) {
	var hosts []string
	client := newTestClient(t, "orders", httpcall.OptCluster(httpcall.ClusterConfig{
		BaseURLs: []string{"https://a.test", "https://b.test", "https://c.test"},
	}), httpcall.OptResty(func(r *resty.Client) {
		r.SetTransport(roundTripFunc(func(req *http.Request) (*http.Response, error) {
			hosts = append(hosts, req.URL.Host)
			switch req.URL.Host {
			case "a.test":
				return nil, io.EOF
			case "b.test":
				return nil, io.ErrUnexpectedEOF
			}
			return response(req, http.StatusOK), nil
		}))
	}))
	defer client.Close()
	req := client.Request(t.Context())
	if _, err := req.Get("/items"); !errors.Is(err, io.ErrUnexpectedEOF) || req.Attempt != 2 {
		t.Fatalf("第二次失败应直接返回最后的传输错误: attempts=%d err=%v", req.Attempt, err)
	}
	for range 2 {
		if _, err := client.Request(t.Context()).Get("/items"); err != nil {
			t.Fatal(err)
		}
	}
	if got := strings.Join(hosts, ","); got != "a.test,b.test,c.test,c.test" {
		t.Fatalf("两个传输故障节点都应摘除: %s", got)
	}
}

func TestClusterSwitchKeepsSelectedNode(t *testing.T) {
	var client *httpcall.Client
	client = newTestClient(t, "switch", httpcall.OptCluster(httpcall.ClusterConfig{
		BaseURLs: []string{"https://a.test", "https://b.test"},
	}), httpcall.OptResty(func(r *resty.Client) {
		r.OnBeforeRequest(func(_ *resty.Client, req *resty.Request) error {
			if req.Attempt == 2 {
				// 在决定切换与第二次发送之间，模拟其他请求摘除 B。
				for range 2 {
					// 流式请求不重放，避免嵌套触发本回调。
					_, err := client.Request(t.Context()).SetBody(strings.NewReader("item")).Post("/other")
					if errors.Is(err, io.EOF) {
						return nil
					}
				}
				t.Fatal("未触发 B 的传输故障")
			}
			return nil
		})
		r.SetTransport(roundTripFunc(func(req *http.Request) (*http.Response, error) {
			if req.URL.Host == "a.test" {
				return response(req, 503), nil
			}
			if req.URL.Path == "/other" {
				return nil, io.EOF
			}
			return response(req, 200), nil
		}))
	}))
	defer client.Close()
	resp, err := client.Request(t.Context()).Get("/items")
	if err != nil || resp.StatusCode() != 200 || resp.Request.Attempt != 2 {
		t.Fatalf("应使用已选定的备用节点: resp=%v err=%v", resp, err)
	}
}

func TestClusterPostSwitchesOnce(t *testing.T) {
	var hits clusterHits
	client := newClusterClient(t, httpcall.ClusterConfig{
		BaseURLs: []string{hits.node(t, "A", 503), hits.node(t, "B", 504), hits.node(t, "C", 200)},
	})
	resp, err := client.Request(t.Context()).SetBody("order-1").Post("/items?q=test")
	if got := hits.take(); err != nil || resp.StatusCode() != 504 || got != "AB" {
		t.Fatalf("POST 应保留第二个节点的响应: hits=%s resp=%v err=%v", got, resp, err)
	}
}

func TestClusterConnectionFailure(t *testing.T) {
	var hits clusterHits
	healthy := hits.node(t, "B", 200)
	down := httptest.NewServer(http.NotFoundHandler())
	down.Close()
	client := newClusterClient(t, httpcall.ClusterConfig{BaseURLs: []string{down.URL, healthy}})
	resp, err := client.Request(t.Context()).Head("/items?q=test")
	if err != nil || resp.StatusCode() != 200 || hits.take() != "B" {
		t.Fatalf("连接失败后应切换到第二个节点: resp=%v err=%v", resp, err)
	}
}

func TestClusterDNSNotFound(t *testing.T) {
	var hosts []string
	client := newTestClient(t, "dns", httpcall.OptCluster(httpcall.ClusterConfig{
		BaseURLs: []string{"https://one.test", "https://two.test"},
	}), httpcall.OptResty(func(r *resty.Client) {
		r.SetTransport(roundTripFunc(func(req *http.Request) (*http.Response, error) {
			hosts = append(hosts, req.URL.Host)
			if req.URL.Path == "/proxy" {
				return nil, &net.DNSError{
					Name:       "proxy.test",
					Err:        "no such host",
					IsNotFound: true,
				}
			}
			if req.URL.Host == "one.test" {
				return nil, &net.DNSError{
					Name:       req.URL.Host,
					Err:        "no such host",
					IsNotFound: true,
				}
			}
			return response(req, http.StatusOK), nil
		}))
	}))
	defer client.Close()
	for range 2 {
		if _, err := client.Request(t.Context()).Get("/items"); err != nil {
			t.Fatal(err)
		}
	}
	if got := strings.Join(hosts, ","); got != "one.test,two.test,two.test" {
		t.Fatalf("域名不存在时应换节点并摘除原节点: %s", got)
	}
	hosts = nil
	if _, err := client.Request(t.Context()).Get("/proxy"); err == nil || len(hosts) != 1 {
		t.Fatalf("代理域名不存在时不应切换节点: hosts=%v err=%v", hosts, err)
	}
}

func TestClusterPoolWaitTimeout(t *testing.T) {
	first := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/slow" {
			<-r.Context().Done()
			return
		}
		_, _ = io.WriteString(w, "A")
	}))
	defer first.Close()
	second := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "B")
	}))
	defer second.Close()
	client := newTestClient(t, "pool", httpcall.OptCluster(httpcall.ClusterConfig{
		BaseURLs: []string{first.URL, second.URL},
	}), httpcall.OptResty(func(r *resty.Client) {
		r.GetClient().Transport.(*http.Transport).MaxConnsPerHost = 1
		r.SetTimeout(200 * time.Millisecond)

	}))
	defer client.Close()

	// 共用连接池，暂不读取响应体，占住 A 唯一的 HTTP/1.1 连接。
	holder := &http.Client{Transport: client.Resty().GetClient().Transport}
	held, err := holder.Get(first.URL)
	if err != nil {
		t.Fatal(err)
	}
	check := func(path, want string, attempts int) {
		t.Helper()
		resp, err := client.Request(t.Context()).Get(path)
		if err != nil || resp.String() != want || resp.Request.Attempt != attempts {
			t.Fatalf("%s 应在第 %d 次尝试收到 %s: resp=%v err=%v", path, attempts, want, resp, err)
		}
	}
	func() {
		defer held.Body.Close()
		check("/queued", "B", 2)
	}()
	check("/available", "A", 1)
	check("/next", "B", 1)
	// 真正发出请求后等待响应超时，仍须摘除 A。
	check("/slow", "B", 2)
	check("/next", "B", 1)
}

func TestSingleNodeTransportFailure(t *testing.T) {
	logs := captureLogs(t)
	var calls int
	client := newTestClient(t, "orders", httpcall.OptCluster(httpcall.ClusterConfig{
		BaseURLs: []string{"https://one.test/api"},
	}), httpcall.OptResty(func(r *resty.Client) {
		r.SetTransport(roundTripFunc(func(req *http.Request) (*http.Response, error) {
			calls++
			if req.URL.String() != "https://one.test/api/items" {
				t.Errorf("单节点选址错误: %s", req.URL)
			}
			return nil, io.EOF
		}))
	}))
	defer client.Close()
	stderr := captureStderr(t, func() {
		if _, err := client.Request(t.Context()).Get("/items"); !errors.Is(err, io.EOF) {
			t.Errorf("单节点应保留传输错误: %v", err)
		}
	})
	if calls != 1 || stderr != "" {
		t.Fatalf("单节点应只发送一次且无重试诊断: calls=%d stderr=%q", calls, stderr)
	}
	if got := records(t, logs); len(got) != 1 || got[0]["msg"] != "HttpCall" || got[0]["level"] != "ERROR" {
		t.Fatalf("单节点故障应只记录一次调用结果: %v", got)
	}
}

func TestClusterSingleAttemptStillExcludesFailedNode(t *testing.T) {
	var hosts []string
	client := newTestClient(t, "orders", httpcall.OptCluster(httpcall.ClusterConfig{
		BaseURLs: []string{"https://one.test", "https://two.test"},
	}), httpcall.OptResty(func(r *resty.Client) {
		r.SetTransport(roundTripFunc(func(req *http.Request) (*http.Response, error) {
			hosts = append(hosts, req.URL.Host)
			if req.URL.Host == "one.test" {
				return nil, io.EOF
			}
			return response(req, http.StatusServiceUnavailable), nil
		}))
	}))
	defer client.Close()
	req := client.Request(t.Context()).SetBody(strings.NewReader("item"))
	if _, err := req.Post("/items"); !errors.Is(err, io.EOF) || req.Attempt != 1 {
		t.Fatalf("流式写入时应保留首次传输错误: %v", err)
	}
	// A 已摘除，B 返回 503 时没有可切换的节点，应保留该响应。
	for range 2 {
		resp, err := client.Request(t.Context()).Get("/items")
		if err != nil || resp.StatusCode() != 503 || resp.Request.Attempt != 1 {
			t.Fatalf("应返回唯一可用节点的响应: resp=%v err=%v", resp, err)
		}
	}
	if got := strings.Join(hosts, ","); got != "one.test,two.test,two.test" {
		t.Fatalf("流式写入时仍应摘除断连节点: %s", got)
	}
}

func TestClusterDisableRetryKeepsRoundRobin(t *testing.T) {
	var hits clusterHits
	client := newClusterClient(t, httpcall.ClusterConfig{
		BaseURLs:     []string{hits.node(t, "A", 503), hits.node(t, "B", 502)},
		DisableRetry: true,
	})
	resp, err := client.Request(t.Context()).SetBody("order-1").Post("/items?q=test")
	if got := hits.take(); err != nil || resp.StatusCode() != 503 || got != "A" {
		t.Fatalf("写入只能发送一次: hits=%s resp=%v err=%v", got, resp, err)
	}
	for _, want := range []string{"B", "A"} {
		resp, err := client.Request(t.Context()).Get("/items?q=test")
		if got := hits.take(); err != nil || resp.Request.Attempt != 1 || got != want {
			t.Fatalf("禁用切换后仍应逐次轮询: hits=%s want=%s err=%v", got, want, err)
		}
	}
}

func TestOrdinaryRequestDoesNotRetry(t *testing.T) {
	client := newTestClient(t, "ordinary", httpcall.OptResty(func(r *resty.Client) {
		r.SetTransport(roundTripFunc(func(req *http.Request) (*http.Response, error) {
			if req.URL.Path == "/disconnect" {
				return nil, io.EOF
			}
			return response(req, http.StatusServiceUnavailable), nil
		}))
	}))
	defer client.Close()
	req := client.Request(t.Context())
	if _, err := req.Get("https://one.test/disconnect"); !errors.Is(err, io.EOF) || req.Attempt != 1 {
		t.Fatalf("普通模式断连应直接返回: attempt=%d err=%v", req.Attempt, err)
	}
	req = client.Request(t.Context())
	if resp, err := req.Get("https://one.test/busy"); err != nil || resp.StatusCode() != 503 || req.Attempt != 1 {
		t.Fatalf("普通模式应直接返回 503: attempt=%d err=%v", req.Attempt, err)
	}
}

func TestRejectRestyRetryConfig(t *testing.T) {
	for name, configure := range map[string]func(*resty.Client){
		"次数":   func(r *resty.Client) { r.SetRetryCount(1) },
		"等待":   func(r *resty.Client) { r.SetRetryWaitTime(time.Millisecond) },
		"等待上限": func(r *resty.Client) { r.SetRetryMaxWaitTime(time.Second) },
		"条件":   func(r *resty.Client) { r.AddRetryAfterErrorCondition() },
		"钩子":   func(r *resty.Client) { r.AddRetryHook(func(*resty.Response, error) {}) },
		"退避": func(r *resty.Client) {
			r.SetRetryAfter(func(*resty.Client, *resty.Response) (time.Duration, error) {
				return time.Second, nil
			})
		},
		"重置读取器": func(r *resty.Client) { r.SetRetryResetReaders(true) },
	} {
		for _, mode := range []string{"普通", "集群"} {
			t.Run(mode+"/"+name, func(t *testing.T) {
				opts := []httpcall.Option{httpcall.OptResty(configure)}
				if mode == "集群" {
					opts = append(opts, httpcall.OptCluster(httpcall.ClusterConfig{
						BaseURLs: []string{"https://one.test", "https://two.test"},
					}))
				}
				client, err := httpcall.New("reject", opts...)
				if client != nil || err == nil || !strings.Contains(err.Error(), "Resty retry") {
					t.Fatalf("必须明确拒绝 Resty 重试配置: client=%v err=%v", client, err)
				}
			})
		}
	}
}

func TestRequestSkipsRetryConfigCheck(t *testing.T) {
	for mode, opt := range map[string]httpcall.Option{"普通": nil, "集群": twoNodeCluster()} {
		t.Run(mode, func(t *testing.T) {
			client := newTestClient(t, "orders", opt)
			defer client.Close()
			// 仅模拟旧调用方改写配置，验证创建请求不再触发 panic，不发送请求。
			client.Resty().SetRetryCount(3)
			ctx := t.Context()
			if req := client.Request(ctx); req.Context() != ctx {
				t.Fatal("请求未保留调用方上下文")
			}
		})
	}
}

func TestClusterSwitchesImmediately(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client := newTestClient(t, "wait", httpcall.OptCluster(httpcall.ClusterConfig{
			BaseURLs: []string{"https://one.test", "https://two.test"},
		}))
		defer client.Close()
		client.Resty().SetTransport(roundTripFunc(func(req *http.Request) (*http.Response, error) {
			return response(req, 504), nil
		}))
		start := time.Now()
		resp, err := client.Request(t.Context()).Get("/items")
		if err != nil || resp.Request.Attempt != 2 || time.Since(start) >= time.Microsecond {
			t.Fatalf("应立即切换一次: resp=%v err=%v elapsed=%s", resp, err, time.Since(start))
		}
	})
}

func TestClusterCallerCancellationKeepsNode(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	first := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/cancel" {
			cancel()
			select {
			case <-r.Context().Done():
			case <-time.After(3 * time.Second):
				t.Error("下游没有收到请求取消")
			}
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(first.Close)
	var hits clusterHits
	client := newClusterClient(t, httpcall.ClusterConfig{
		BaseURLs: []string{first.URL, hits.node(t, "B", 200)},
	})
	if _, err := client.Request(ctx).Get("/cancel"); !errors.Is(err, context.Canceled) {
		t.Fatalf("主动取消应结束请求: %v", err)
	}
	for _, status := range []int{200, 204} {
		resp, err := client.Request(t.Context()).Get("/items?q=test")
		if err != nil || resp.StatusCode() != status {
			t.Fatalf("取消后应继续轮询两个节点: want=%d resp=%v err=%v", status, resp, err)
		}
	}
}

func TestClusterConcurrentRoundRobin(t *testing.T) {
	var hits clusterHits
	client := newClusterClient(t, httpcall.ClusterConfig{
		BaseURLs: []string{hits.node(t, "A", 200), hits.node(t, "B", 200), hits.node(t, "C", 200)},
	})
	var wg sync.WaitGroup
	for range 30 {
		wg.Go(func() {
			if _, err := client.Request(t.Context()).Get("/items?q=test"); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	got := hits.take()
	for _, node := range []string{"A", "B", "C"} {
		if strings.Count(got, node) != 10 {
			t.Fatalf("并发请求未平均分配: %s", got)
		}
	}
}

func TestClusterAttemptLogAndRetryBudget(t *testing.T) {
	buf := captureLogs(t)
	ctx := logit.WithStart(logit.WithContext(t.Context()))
	logit.AddMeta(ctx, logit.Str(logit.LogId, "request-id"))
	var hosts []string
	client := newTestClient(t, "orders",
		httpcall.OptPropagateLogID(true),
		httpcall.OptCluster(httpcall.ClusterConfig{
			BaseURLs: []string{"https://one.test/api", "https://two.test/v2", "https://three.test"},
		}),
		httpcall.OptResty(func(r *resty.Client) {
			r.SetTransport(roundTripFunc(func(req *http.Request) (*http.Response, error) {
				hosts = append(hosts, req.URL.Host)
				if req.Header.Get(httpcall.TraceHeader) != "request-id" || req.URL.Query().Get("q") != "filter" {
					t.Fatalf("重试丢失请求头或参数: %v", req)
				}
				return response(req, 503), nil
			}))
		}),
	)
	defer client.Close()
	resp, err := client.Request(ctx).SetQueryParam("q", "filter").Get("/items")
	if err != nil || resp.StatusCode() != 503 || strings.Join(hosts, ",") != "one.test,two.test" {
		t.Fatalf("重试预算或响应错误: %v %v %v", hosts, resp, err)
	}
	logit.InfoDuration(ctx, "done")
	var results int
	for _, record := range records(t, buf) {
		switch record["msg"] {
		case "HttpCall":
			results++
			d := downstreamDetails(t, record)
			nodes, ok := d["attempted_nodes"].([]any)
			if !ok || len(nodes) != 2 || nodes[0] != hosts[0] || nodes[1] != hosts[1] ||
				d["attempt"] != float64(2) || d["url"] != "https://two.test/v2/items" {
				t.Fatalf("集群请求日志错误: %v", d)
			}
		case "done":
			if record["HttpCall_orders_1_duration_ms"] == nil || record["HttpCall_orders_2_duration_ms"] != nil {
				t.Fatalf("重试应合计一次耗时: %v", record)
			}
		}
	}
	if results != 1 {
		t.Fatalf("应记录一次结果: %s", buf)
	}
}

func TestClusterStreamBodyIsNotReplayed(t *testing.T) {
	for _, setLength := range []bool{false, true} {
		var hits clusterHits
		client := newClusterClient(t, httpcall.ClusterConfig{
			BaseURLs: []string{hits.node(t, "A", 503), hits.node(t, "B", 200)},
		})
		resp, err := client.Request(t.Context()).
			SetContentLength(setLength).
			SetBody(strings.NewReader("order-1")).
			Post("/items?q=test")
		if got := hits.take(); err != nil || resp.StatusCode() != 503 || got != "A" {
			t.Fatalf("流式请求不应重放: SetContentLength=%v hits=%s resp=%v err=%v", setLength, got, resp, err)
		}
	}
}

func TestClusterEmptyPostCanRetry(t *testing.T) {
	for name, body := range map[string]any{"空请求体": nil, "显式空请求体": http.NoBody} {
		t.Run(name, func(t *testing.T) {
			var hosts []string
			client := newTestClient(t, "empty", httpcall.OptCluster(httpcall.ClusterConfig{
				BaseURLs: []string{"https://one.test", "https://two.test"},
			}), httpcall.OptResty(func(r *resty.Client) {
				r.SetTransport(roundTripFunc(func(req *http.Request) (*http.Response, error) {
					hosts = append(hosts, req.URL.Host)
					if req.URL.Host == "one.test" {
						return response(req, 503), nil
					}
					return response(req, 200), nil
				}))
			}))
			defer client.Close()
			resp, err := client.Request(t.Context()).SetBody(body).Post("/refresh")
			if got := strings.Join(hosts, ","); err != nil || resp.StatusCode() != 200 || got != "one.test,two.test" {
				t.Fatalf("空 POST 应切换节点: hosts=%s resp=%v err=%v", got, resp, err)
			}
		})
	}
}

func TestClusterMultipartIsNotReplayed(t *testing.T) {
	var hits clusterHits
	client := newClusterClient(t, httpcall.ClusterConfig{
		BaseURLs: []string{hits.node(t, "A", 503), hits.node(t, "B", 200)},
	})
	resp, err := client.Request(t.Context()).
		SetFileReader("file", "order.txt", strings.NewReader("order-1")).
		Put("/items?q=test")
	if err != nil || resp.StatusCode() != 503 || hits.take() != "A" {
		t.Fatalf("multipart 请求不应重放: resp=%v err=%v", resp, err)
	}
}

func TestClusterResponseErrorDoesNotExcludeHealthyNode(t *testing.T) {
	var hosts []string
	var callbackErr error
	client := newTestClient(t, "decode", httpcall.OptCluster(httpcall.ClusterConfig{
		BaseURLs: []string{"https://one.test", "https://two.test"},
	}), httpcall.OptResty(func(r *resty.Client) {
		r.SetTransport(roundTripFunc(func(req *http.Request) (*http.Response, error) {
			hosts = append(hosts, req.URL.Host)
			return response(req, 200), nil
		}))
		r.OnAfterResponse(func(_ *resty.Client, _ *resty.Response) error {
			return callbackErr
		})
	}))
	defer client.Close()
	for _, want := range []error{context.DeadlineExceeded, io.EOF, io.ErrUnexpectedEOF} {
		callbackErr = want
		if _, err := client.Request(t.Context()).Get("/items"); !errors.Is(err, want) {
			t.Fatalf("应保留业务回调错误: got=%v want=%v", err, want)
		}
	}
	if got := strings.Join(hosts, ","); got != "one.test,two.test,one.test" {
		t.Fatalf("业务回调错误不应摘除或切换节点: %s", got)
	}
}

func TestClusterTruncatedResponseCanRetry(t *testing.T) {
	for name, partial := range map[string]string{"未读到数据": "", "读取部分数据": "partial"} {
		t.Run(name, func(t *testing.T) {
			var hosts []string
			client := newTestClient(t, "truncated", httpcall.OptCluster(httpcall.ClusterConfig{
				BaseURLs: []string{"https://one.test", "https://two.test"},
			}), httpcall.OptResty(func(r *resty.Client) {
				r.SetTransport(roundTripFunc(func(req *http.Request) (*http.Response, error) {
					hosts = append(hosts, req.URL.Host)
					res := response(req, 200)
					if req.URL.Host == "one.test" {
						res.Body = io.NopCloser(io.MultiReader(strings.NewReader(partial), iotest.ErrReader(io.ErrUnexpectedEOF)))
					}
					return res, nil
				}))
			}))
			defer client.Close()
			for range 2 {
				if _, err := client.Request(t.Context()).Get("/items"); err != nil {
					t.Fatalf("读取中断应切换节点: %v", err)
				}
			}
			if got := strings.Join(hosts, ","); got != "one.test,two.test,two.test" {
				t.Fatalf("读取中断应摘除节点: %s", got)
			}
		})
	}
}

func TestClusterHTTP2StreamInterruption(t *testing.T) {
	for _, tc := range []struct {
		name         string
		status       int
		disableRetry bool
	}{
		{"响应头前中断", 0, false},
		{"正文中断", 200, false},
		{"响应头前中断且禁止切换", 0, true},
		{"正文中断且禁止切换", 200, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			first := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.ProtoMajor != 2 {
					t.Errorf("期望使用 HTTP/2，实际为 %s", r.Proto)
				}
				if tc.status != 0 {
					w.WriteHeader(tc.status)
					_, _ = io.WriteString(w, "partial")
					w.(http.Flusher).Flush()
				}
				panic(http.ErrAbortHandler)
			}))
			first.EnableHTTP2 = true
			first.StartTLS()
			defer first.Close()

			var hits clusterHits
			client := newTestClient(t, "orders", httpcall.OptCluster(httpcall.ClusterConfig{
				BaseURLs:     []string{first.URL, hits.node(t, "B", 204)},
				DisableRetry: tc.disableRetry,
			}), httpcall.OptResty(func(r *resty.Client) {
				r.SetTransport(first.Client().Transport.(*http.Transport).Clone())
			}))
			defer client.Close()
			const path = "/items?q=test"
			req := client.Request(t.Context())
			resp, err := req.Get(path)
			if tc.disableRetry {
				// 响应头前的错误经 net/http 包装，读正文时直接返回流错误。
				streamErr, ok := errors.AsType[http2.StreamError](err)
				_, wrapped := errors.AsType[*url.Error](err)
				if !ok || streamErr.Code != http2.ErrCodeInternal || wrapped != (tc.status == 0) ||
					req.Attempt != 1 || resp == nil || resp.StatusCode() != tc.status {
					t.Fatalf("应保留首次中断结果: attempts=%d resp=%v err=%v", req.Attempt, resp, err)
				}
			} else if err != nil || req.Attempt != 2 || resp.StatusCode() != 204 {
				t.Fatalf("中断后应切换到备用节点: attempts=%d resp=%v err=%v", req.Attempt, resp, err)
			}
			// 即使禁止切换，之后的轮询也应跳过故障节点。
			for range 2 {
				resp, err := client.Request(t.Context()).Get(path)
				if err != nil || resp.Request.Attempt != 1 || resp.StatusCode() != 204 {
					t.Fatalf("故障节点未摘除: resp=%v err=%v", resp, err)
				}
			}
		})
	}
}

func TestClusterHTTP2StreamErrorPolicy(t *testing.T) {
	for _, tc := range []struct {
		name     string
		code     http2.ErrCode
		cancel   bool
		attempts int
		want     string
	}{
		{"两次中断", http2.ErrCodeInternal, false, 2, "a,b,c,c,c"},
		{"对端取消流", http2.ErrCodeCancel, false, 1, "a,b,c,a"},
		{"调用方取消", http2.ErrCodeInternal, true, 1, "a,b,c,a"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var hosts []string
			var lastURL string
			client := newTestClient(t, "orders", httpcall.OptCluster(httpcall.ClusterConfig{
				BaseURLs: []string{"https://a", "https://b", "https://c"},
			}), httpcall.OptResty(func(r *resty.Client) {
				r.SetTransport(roundTripFunc(func(req *http.Request) (*http.Response, error) {
					hosts = append(hosts, req.URL.Host)
					if req.URL.Path == "/fail" {
						lastURL = req.URL.String()
						if tc.cancel {
							cancel()
						}
						return nil, http2.StreamError{Code: tc.code}
					}
					return response(req, http.StatusOK), nil
				}))
			}))
			defer client.Close()
			req := client.Request(ctx)
			_, err := req.Get("/fail")
			urlErr, ok := errors.AsType[*url.Error](err)
			if !ok || urlErr.URL != lastURL || req.Attempt != tc.attempts {
				t.Fatalf("应返回最后一次错误: attempts=%d err=%v", req.Attempt, err)
			}
			for range 3 {
				if _, err := client.Request(t.Context()).Get("/items"); err != nil {
					t.Fatal(err)
				}
			}
			if got := strings.Join(hosts, ","); got != tc.want {
				t.Fatalf("节点访问顺序为 %s，期望 %s", got, tc.want)
			}
		})
	}
}

type countedBody struct {
	io.Reader
	closes int
}

func (b *countedBody) Close() error {
	b.closes++
	return nil
}

func TestClusterRetryClosesBodyOnce(t *testing.T) {
	for _, tc := range []struct {
		name   string
		stream bool
		broken bool
		limit  bool
	}{
		{name: "普通响应"},
		{name: "读取中断", broken: true},
		{name: "限长读取中断", broken: true, limit: true},
		{name: "流式响应", stream: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			first := &countedBody{Reader: strings.NewReader("busy")}
			last := &countedBody{Reader: strings.NewReader("ok")}
			client := newTestClient(t, "orders", httpcall.OptCluster(httpcall.ClusterConfig{
				BaseURLs: []string{"https://one.test", "https://two.test"},
			}), httpcall.OptResty(func(r *resty.Client) {
				r.SetTransport(roundTripFunc(func(req *http.Request) (*http.Response, error) {
					res := response(req, 200)
					res.Body = last
					if req.URL.Host == "one.test" {
						res.Body = first
						if tc.broken {
							first.Reader = iotest.ErrReader(io.ErrUnexpectedEOF)
						} else {
							res.StatusCode = 503
						}
					}
					return res, nil
				}))
			}))
			defer client.Close()
			req := client.Request(t.Context()).SetDoNotParseResponse(tc.stream)
			if tc.limit {
				req.SetDebug(true).SetResponseBodyLimit(2)
			}
			resp, err := req.Get("/items")
			if err != nil || resp.StatusCode() != 200 {
				t.Fatalf("应切换到第二个节点: resp=%v err=%v", resp, err)
			}
			if tc.stream {
				if last.closes != 0 {
					t.Fatal("最终流式响应应由调用方关闭")
				}
				_ = resp.RawBody().Close()
			}
			if first.closes != 1 || last.closes != 1 {
				t.Fatalf("响应体应各关闭一次: first=%d last=%d", first.closes, last.closes)
			}
		})
	}
}

func TestClusterGatewayProcessingError(t *testing.T) {
	for _, tc := range []struct {
		name           string
		status         int
		stream, output bool
		want           error
	}{
		{"流式响应日志失败", 502, true, false, io.ErrUnexpectedEOF},
		{"普通响应日志失败", 503, false, false, errors.New("响应日志失败")},
		{"输出文件创建失败", 503, false, true, nil},
		{"响应超限", 504, false, false, resty.ErrResponseBodyTooLarge},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := &countedBody{Reader: strings.NewReader("busy")}
			var attempts int
			client := newTestClient(t, "orders", twoNodeCluster(), httpcall.OptResty(func(r *resty.Client) {
				r.SetTransport(roundTripFunc(func(req *http.Request) (*http.Response, error) {
					attempts++
					res := response(req, tc.status)
					res.Body = body
					return res, nil
				}))
				if !tc.output && tc.want != resty.ErrResponseBodyTooLarge {
					r.SetDebug(true).OnResponseLog(func(*resty.ResponseLog) error { return tc.want })
				}
			}))
			defer client.Close()
			req := client.Request(t.Context()).SetDoNotParseResponse(tc.stream)
			if tc.output {
				req.SetOutput(t.TempDir()) // 目录不能作为输出文件打开。
			} else if tc.want == resty.ErrResponseBodyTooLarge {
				req.SetResponseBodyLimit(2)
			}
			resp, err := req.Get("/items")
			if attempts != 1 || resp == nil || resp.StatusCode() != tc.status {
				t.Fatalf("应保留首次响应: attempts=%d resp=%v err=%v", attempts, resp, err)
			}
			if tc.output {
				if _, ok := errors.AsType[*fs.PathError](err); !ok {
					t.Fatalf("应返回文件创建错误: %v", err)
				}
			} else if !errors.Is(err, tc.want) {
				t.Fatalf("应保留原始错误: %v", err)
			}
			if tc.stream || tc.output {
				if body.closes != 0 {
					t.Fatal("不应提前关闭返回给调用方的响应体")
				}
				_ = resp.RawBody().Close()
			}
			if body.closes != 1 {
				t.Fatalf("响应体关闭了 %d 次", body.closes)
			}
		})
	}
}

func TestClusterGatewayCallbackError(t *testing.T) {
	var hits clusterHits
	want := errors.New("业务拒绝响应")
	client := newTestClient(t, "orders", httpcall.OptCluster(httpcall.ClusterConfig{
		BaseURLs: []string{hits.node(t, "A", 503), hits.node(t, "B", 200)},
	}), httpcall.OptResty(func(r *resty.Client) {
		r.OnAfterResponse(func(_ *resty.Client, resp *resty.Response) error {
			if resp.StatusCode() == 503 {
				return want
			}
			return nil
		})
	}))
	defer client.Close()
	resp, err := client.Request(t.Context()).Get("/items?q=test")
	if got := hits.take(); !errors.Is(err, want) || resp.StatusCode() != 503 || got != "A" {
		t.Fatalf("应保留回调错误并停止重试: hits=%s resp=%v err=%v", got, resp, err)
	}
	if _, err := client.Request(t.Context()).Get("/items?q=test"); err != nil {
		t.Fatal(err)
	}
	_, err = client.Request(t.Context()).Get("/items?q=test")
	if got := hits.take(); !errors.Is(err, want) || got != "BA" {
		t.Fatalf("回调错误不应摘除 503 节点: hits=%s err=%v", got, err)
	}
}

func TestClusterEmptyJSONResponseKeepsNode(t *testing.T) {
	var hosts []string
	client := newTestClient(t, "decode", httpcall.OptCluster(httpcall.ClusterConfig{
		BaseURLs: []string{"https://one.test", "https://two.test"},
	}), httpcall.OptResty(func(r *resty.Client) {
		r.SetTransport(roundTripFunc(func(req *http.Request) (*http.Response, error) {
			hosts = append(hosts, req.URL.Host)
			res := response(req, 200)
			res.Header.Set("Content-Type", "application/json")
			res.Body = http.NoBody
			return res, nil
		}))
	}))
	defer client.Close()
	for range 3 {
		_, err := client.Request(t.Context()).SetResult(&struct{}{}).Get("/items")
		if _, ok := errors.AsType[*json.SyntaxError](err); !ok {
			t.Fatalf("空响应应返回标准 JSON 语法错误: %v", err)
		}
	}
	if got := strings.Join(hosts, ","); got != "one.test,two.test,one.test" {
		t.Fatalf("空响应解码失败不应重试或摘除节点: %s", got)
	}
}

func TestClusterRetryPreparationURL(t *testing.T) {
	buf := captureLogs(t)
	client := newTestClient(t, "orders", httpcall.OptCluster(httpcall.ClusterConfig{
		BaseURLs: []string{"https://one.test", "https://two.test/v2"},
	}), httpcall.OptResty(func(r *resty.Client) {
		r.OnBeforeRequest(func(_ *resty.Client, req *resty.Request) error {
			if req.Attempt == 2 {
				req.SetBody(make(chan int))
			}
			return nil
		})
		r.SetTransport(roundTripFunc(func(req *http.Request) (*http.Response, error) {
			return response(req, 503), nil
		}))
	}))
	defer client.Close()
	if _, err := client.Request(t.Context()).Post("/items?q=test"); err == nil {
		t.Fatal("第二次构造请求体应失败")
	}
	logs := records(t, buf)
	d := downstreamDetails(t, logs[len(logs)-1])
	if d["url"] != "https://two.test/v2/items" || d["attempt"] != float64(2) {
		t.Fatalf("构造失败应记录本轮选址并省略查询参数: %v", d)
	}
}
