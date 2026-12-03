package httpcall

import (
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

func TestSingleNodeSkipsMonitor(t *testing.T) {
	client := New("single", OptCluster(ClusterConfig{
		BaseURLs: []string{"https://one.test/api"},
	}))
	defer client.Close()
	if client.cluster.cancel != nil {
		t.Fatal("单节点不会持续摘除，不应启动探测任务")
	}
}

func TestClusterProbeRecovery(t *testing.T) {
	for name, path := range map[string]string{"TCP": "", "HTTP": "/health"} {
		t.Run(name, func(t *testing.T) {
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
						w.WriteHeader(http.StatusServiceUnavailable)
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
			client := New("recovery", OptCluster(ClusterConfig{
				BaseURLs:      []string{first.URL + "/v1", second.URL},
				CheckInterval: 20 * time.Millisecond,
				CheckTimeout:  100 * time.Millisecond,
				HealthPath:    path,
			}))
			defer client.Close()
			get := func() {
				t.Helper()
				resp, err := client.Request(t.Context()).Get("/items")
				if err != nil || resp.StatusCode() != http.StatusOK {
					t.Fatalf("请求未成功: resp=%v err=%v", resp, err)
				}
			}
			get()
			deadline := time.Now().Add(3 * time.Second)
			for {
				if _, down := client.cluster.excluded(client.cluster.nodes[0]); !down {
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
			if path != "" && probes.Load() != 3 {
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
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		started <- struct{}{}
		<-r.Context().Done()
		canceled <- struct{}{}
	}))
	defer first.Close()
	second := httptest.NewServer(http.NotFoundHandler())
	defer second.Close()
	client := New("close", OptCluster(ClusterConfig{
		BaseURLs:      []string{first.URL, second.URL},
		HealthPath:    "/health",
		CheckInterval: 10 * time.Millisecond,
		CheckTimeout:  10 * time.Second,
	}))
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
	c := newCluster("version", ClusterConfig{
		BaseURLs: []string{"http://a.test", "http://b.test"},
	})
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
		{BaseURLs: []string{"https://a.test"}, MaxAttempts: -1},
		{BaseURLs: []string{"https://a.test"}, HealthPath: "//other.test"},
		{BaseURLs: []string{"https://a.test"}, CheckInterval: -time.Second},
	} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("无效配置被接受: %+v", cfg)
				}
			}()
			client := New("invalid", OptCluster(cfg))
			_ = client.Close()
		}()
	}
}
