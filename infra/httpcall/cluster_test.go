package httpcall_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"testing/iotest"
	"time"

	"github.com/bpcoder16/pixiu/infra/httpcall"
	"github.com/bpcoder16/pixiu/logit"
	"github.com/go-resty/resty/v2"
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
	client := httpcall.New("orders", httpcall.OptLogRequests(false), httpcall.OptCluster(cfg))
	t.Cleanup(func() {
		if err := client.Close(); err != nil {
			t.Error(err)
		}
	})
	return client
}

func TestClusterRequestRouting(t *testing.T) {
	for _, tc := range []struct {
		name        string
		statuses    []int
		maxAttempts int
		want        []string
	}{
		{"正常轮询", []int{200, 200, 200}, 0, []string{"A", "B", "C", "A"}},
		{"跳过摘除节点", []int{502, 200, 200}, 0, []string{"AB", "C", "B", "C"}},
		{"第二次失败留待下次请求", []int{503, 504, 200}, 0, []string{"AB", "C", "C"}},
		{"全部摘除立即重置", []int{502, 503, 504}, 0, []string{"AB", "CA", "BC", "AB"}},
		{"单节点不重复", []int{503}, 0, []string{"A", "A"}},
		{"业务响应保持轮询", []int{404, 429, 500}, 0, []string{"A", "B", "C", "A", "B", "C"}},
		{"显式尝试四次", []int{502, 503, 504, 200}, 4, []string{"ABCD", "D"}},
		{"节点数少于尝试上限", []int{502, 503, 504}, 4, []string{"ABC", "ABC"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var hits clusterHits
			var urls []string
			for i, status := range tc.statuses {
				urls = append(urls, hits.node(t, string(rune('A'+i)), status))
			}
			client := newClusterClient(t, httpcall.ClusterConfig{
				BaseURLs:    urls,
				MaxAttempts: tc.maxAttempts,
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

func TestClusterRetrySkipsAllVisitedNodesAfterReset(t *testing.T) {
	var hosts []string
	client := httpcall.New("orders", httpcall.OptCluster(httpcall.ClusterConfig{
		BaseURLs: []string{
			"https://a.test",
			"https://b.test",
			"https://c.test",
			"https://d.test",
		},
		MaxAttempts:   4,
		CheckInterval: time.Hour,
	}), httpcall.OptResty(func(r *resty.Client) {
		r.SetRetryWaitTime(time.Millisecond)
		r.SetTransport(roundTripFunc(func(req *http.Request) (*http.Response, error) {
			hosts = append(hosts, req.URL.Host)
			if req.URL.Path == "/ready" || (req.URL.Path == "/items" && req.URL.Host == "a.test") {
				return response(req, http.StatusOK), nil
			}
			return response(req, http.StatusServiceUnavailable), nil
		}))
	}))
	defer client.Close()

	// 先摘除 A，再让下一次请求从 C 开始。C、D、B 依次失败后触发重置。
	if resp, err := client.Request(t.Context()).SetBody(strings.NewReader("order-1")).Post("/seed"); err != nil || resp.StatusCode() != http.StatusServiceUnavailable {
		t.Fatalf("应先摘除 A: resp=%v err=%v", resp, err)
	}
	if resp, err := client.Request(t.Context()).Get("/ready"); err != nil || resp.StatusCode() != http.StatusOK {
		t.Fatalf("应从 B 得到成功响应: resp=%v err=%v", resp, err)
	}
	if got := strings.Join(hosts, ","); got != "a.test,b.test" {
		t.Fatalf("前置请求顺序错误: %s", got)
	}
	hosts = nil

	resp, err := client.Request(t.Context()).Get("/items")
	if got := strings.Join(hosts, ","); err != nil || resp.StatusCode() != http.StatusOK || got != "c.test,d.test,b.test,a.test" {
		t.Fatalf("重置后应跳过已访问节点: hosts=%s resp=%v err=%v", got, resp, err)
	}
}

func TestClusterPostRespectsMaxAttempts(t *testing.T) {
	for _, tc := range []struct {
		maxAttempts int
		want        string
		code        int
	}{
		{0, "AB", 200},
		{1, "A", 503},
		{2, "AB", 200},
	} {
		var hits clusterHits
		client := newClusterClient(t, httpcall.ClusterConfig{
			BaseURLs:    []string{hits.node(t, "A", 503), hits.node(t, "B", 200)},
			MaxAttempts: tc.maxAttempts,
		})
		resp, err := client.Request(t.Context()).SetBody("order-1").Post("/items?q=test")
		if err != nil || resp.StatusCode() != tc.code || hits.take() != tc.want {
			t.Fatalf("POST 重试策略错误: MaxAttempts=%d resp=%v err=%v", tc.maxAttempts, resp, err)
		}
		// 即使当前写入不允许重试，故障节点也应从后续轮询中摘除。
		for range 2 {
			if _, err := client.Request(t.Context()).Get("/items?q=test"); err != nil {
				t.Fatal(err)
			}
		}
		if got := hits.take(); got != "BB" {
			t.Fatalf("后续请求访问了故障节点: %s", got)
		}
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

func TestClusterSingleAttemptStillExcludesFailedNode(t *testing.T) {
	var hits clusterHits
	client := newClusterClient(t, httpcall.ClusterConfig{
		BaseURLs:    []string{hits.node(t, "A", 503), hits.node(t, "B", 200)},
		MaxAttempts: 1,
	})
	for _, want := range []string{"A", "B", "B"} {
		if _, err := client.Request(t.Context()).Get("/items?q=test"); err != nil {
			t.Fatal(err)
		}
		if got := hits.take(); got != want {
			t.Fatalf("单次尝试访问 %s，期望 %s", got, want)
		}
	}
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
	client := httpcall.New("orders",
		httpcall.OptPropagateLogID(true),
		httpcall.OptCluster(httpcall.ClusterConfig{
			BaseURLs: []string{"https://one.test/api", "https://two.test/v2", "https://three.test"},
		}),
		httpcall.OptResty(func(r *resty.Client) {
			r.SetRetryCount(5).SetRetryWaitTime(time.Millisecond)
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
			client := httpcall.New("empty", httpcall.OptCluster(httpcall.ClusterConfig{
				BaseURLs: []string{"https://one.test", "https://two.test"},
			}), httpcall.OptResty(func(r *resty.Client) {
				r.SetRetryWaitTime(time.Millisecond)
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
	client := httpcall.New("decode", httpcall.OptCluster(httpcall.ClusterConfig{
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
			client := httpcall.New("truncated", httpcall.OptCluster(httpcall.ClusterConfig{
				BaseURLs: []string{"https://one.test", "https://two.test"},
			}), httpcall.OptResty(func(r *resty.Client) {
				r.SetRetryWaitTime(time.Millisecond)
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
	}{
		{name: "普通响应"},
		{name: "读取中断", broken: true},
		{name: "流式响应", stream: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			first := &countedBody{Reader: strings.NewReader("busy")}
			last := &countedBody{Reader: strings.NewReader("ok")}
			client := httpcall.New("orders", httpcall.OptCluster(httpcall.ClusterConfig{
				BaseURLs: []string{"https://one.test", "https://two.test"},
			}), httpcall.OptResty(func(r *resty.Client) {
				r.SetRetryWaitTime(time.Millisecond)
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
			resp, err := client.Request(t.Context()).SetDoNotParseResponse(tc.stream).Get("/items")
			if err != nil || resp.StatusCode() != 200 {
				t.Fatalf("应切换到第二个节点: resp=%v err=%v", resp, err)
			}
			if tc.stream {
				_ = resp.RawBody().Close()
			}
			if first.closes != 1 || last.closes != 1 {
				t.Fatalf("响应体应各关闭一次: first=%d last=%d", first.closes, last.closes)
			}
		})
	}
}

func TestClusterGatewayCallbackError(t *testing.T) {
	var hits clusterHits
	want := errors.New("业务拒绝响应")
	client := httpcall.New("orders", httpcall.OptCluster(httpcall.ClusterConfig{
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
	for range 2 {
		if _, err := client.Request(t.Context()).Get("/items?q=test"); err != nil {
			t.Fatal(err)
		}
	}
	if got := hits.take(); got != "BB" {
		t.Fatalf("仍应摘除 503 节点: %s", got)
	}
}

func TestClusterEmptyJSONResponseKeepsNode(t *testing.T) {
	var hosts []string
	client := httpcall.New("decode", httpcall.OptCluster(httpcall.ClusterConfig{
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
	client := httpcall.New("orders", httpcall.OptCluster(httpcall.ClusterConfig{
		BaseURLs: []string{"https://one.test", "https://two.test/v2"},
	}), httpcall.OptResty(func(r *resty.Client) {
		r.SetRetryWaitTime(time.Millisecond)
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
