package httpcall

import (
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

func TestSingleNodeSkipsExclusionAndMonitor(t *testing.T) {
	client, err := New("single", OptCluster(ClusterConfig{
		BaseURLs: []string{"https://one.test/api"},
	}))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if !client.cluster.cfg.DisableRetry {
		t.Fatal("单节点应自动禁用换节点重试")
	}
	if client.cluster.cancel != nil {
		t.Fatal("单节点不应启动探测任务")
	}
	node := client.cluster.nodes[0]
	client.cluster.fail(t.Context(), node, 0)
	if version, down := client.cluster.excluded(node); down || version != 0 {
		t.Fatal("单节点故障不应摘除节点或重置集群")
	}
}

func TestClusterProbeRecovery(t *testing.T) {
	for _, tc := range []struct {
		name         string
		path         string
		disableRetry bool
	}{
		{"TCP", "", false},
		{"HTTP", "/health", false},
		{"禁用切换仍探测恢复", "/health", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var requests, probes atomic.Int32
			first := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/health":
					if r.Method != http.MethodGet {
						t.Errorf("探测方法为 %s", r.Method)
					}
					switch probes.Add(1) {
					case 1:
						http.Redirect(w, r, "/redirect", http.StatusFound)
					case 2:
						// 超时之后下一轮仍须探测，不能提前恢复。
						<-r.Context().Done()
					default:
						w.WriteHeader(http.StatusNoContent)
					}
				case "/v1/items":
					if requests.Add(1) == 1 {
						// 首次业务请求在响应前断开连接，触发摘除和主动探测。
						panic(http.ErrAbortHandler)
					}
				default:
					t.Errorf("探测不应跟随重定向: %s", r.URL)
				}
			}))
			defer first.Close()
			second := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/items" {
					t.Errorf("不应探测可用节点: %s", r.URL)
				}
			}))
			defer second.Close()
			client, err := New("recovery", OptCluster(ClusterConfig{
				BaseURLs:      []string{first.URL + "/v1", second.URL},
				CheckInterval: 20 * time.Millisecond,
				CheckTimeout:  100 * time.Millisecond,
				HealthPath:    tc.path,
				DisableRetry:  tc.disableRetry,
			}))
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close()
			get := func() {
				t.Helper()
				resp, err := client.Request(t.Context()).Get("/items")
				if err != nil || resp.StatusCode() != http.StatusOK {
					t.Fatalf("请求未成功: resp=%v err=%v", resp, err)
				}
			}
			if tc.disableRetry {
				req := client.Request(t.Context())
				if _, err := req.Get("/items"); err == nil || req.Attempt != 1 {
					t.Fatalf("禁用切换应直接返回首次断连错误: attempts=%d err=%v", req.Attempt, err)
				}
			} else {
				get()
			}
			deadline := time.Now().Add(3 * time.Second)
			for {
				if version, down := client.cluster.excluded(client.cluster.nodes[0]); version > 0 && !down {
					break
				}
				if time.Now().After(deadline) {
					t.Fatal("节点未恢复")
				}
				time.Sleep(5 * time.Millisecond)
			}
			get()
			get()
			if requests.Load() != 2 {
				t.Fatalf("恢复节点应重新参与轮询，实际收到 %d 次业务请求", requests.Load())
			}
			if tc.path != "" && probes.Load() != 3 {
				t.Fatalf("应在重定向、超时后由 204 响应恢复，实际探测 %d 次", probes.Load())
			}
		})
	}
}

func TestClusterCloseCancelsProbe(t *testing.T) {
	started := make(chan struct{}, 1)
	canceled := make(chan struct{}, 1)
	first := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/health" {
			panic(http.ErrAbortHandler)
		}
		started <- struct{}{}
		<-r.Context().Done()
		canceled <- struct{}{}
	}))
	defer first.Close()
	second := httptest.NewServer(http.NotFoundHandler())
	defer second.Close()
	client, err := New("close", OptCluster(ClusterConfig{
		BaseURLs:      []string{first.URL, second.URL},
		HealthPath:    "/health",
		CheckInterval: 10 * time.Millisecond,
		CheckTimeout:  10 * time.Second,
	}))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if _, err := client.Request(t.Context()).Get("/items"); err != nil {
		t.Fatal(err)
	}
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("未开始探测")
	}
	done := make(chan error, 1)
	go func() { done <- client.Close() }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("关闭时未及时中断探测")
	}
	select {
	case <-canceled:
	case <-time.After(3 * time.Second):
		t.Fatal("服务器未收到探测取消信号")
	}
}

func TestClusterStaleResultsAfterReset(t *testing.T) {
	c, err := newCluster("version", ClusterConfig{
		BaseURLs: []string{"http://a.test", "http://b.test"},
	})
	if err != nil {
		t.Fatal(err)
	}
	a, b := c.nodes[0], c.nodes[1]
	c.fail(t.Context(), a, 0)
	oldProbe, _ := c.excluded(a)
	c.fail(t.Context(), b, 0)
	// 全量重置前发出的请求，不能把新一轮可用的节点再次摘除。
	c.fail(t.Context(), b, 0)
	if _, down := c.excluded(b); down {
		t.Fatal("旧请求影响了重置后的节点")
	}
	current, _ := c.excluded(a)
	c.fail(t.Context(), a, current)
	c.reportProbe(a, oldProbe, true)
	if _, down := c.excluded(a); !down {
		t.Fatal("上一轮探测错误恢复了新一轮摘除的节点")
	}
}

func TestClusterRejectsInvalidConfig(t *testing.T) {
	for _, cfg := range []ClusterConfig{
		{},
		{BaseURLs: []string{"http://a.test", "http://A.test:80/v1"}},
		{BaseURLs: []string{"https://a.test:65536"}},
		{BaseURLs: []string{"https://a.test"}, HealthPath: "//other.test"},
		{BaseURLs: []string{"https://a.test"}, CheckInterval: -time.Second},
	} {
		if client, err := New("invalid", OptCluster(cfg)); err == nil || client != nil {
			t.Errorf("无效配置应返回错误: %+v, client=%v err=%v", cfg, client, err)
		}
	}
}
