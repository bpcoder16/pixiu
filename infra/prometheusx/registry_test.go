package prometheusx

import (
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/prometheus/client_golang/prometheus"
)

func newRegistry(t *testing.T, cfg Config) *Registry {
	t.Helper()
	r, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func scrape(h http.Handler) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	return w
}

func TestCollectors(t *testing.T) {
	for _, tc := range []struct {
		name string
		cfg  Config
	}{
		{"default", Config{}},
		{"process only", Config{DisableGoRuntime: true}},
		{"runtime only", Config{DisableProcess: true}},
		{"empty", Config{DisableGoRuntime: true, DisableProcess: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := scrape(newRegistry(t, tc.cfg).Handler())
			if w.Code != http.StatusOK {
				t.Fatalf("抓取状态 = %d，响应 = %s", w.Code, w.Body)
			}
			body := w.Body.String()
			if strings.Contains(body, "\ngo_goroutines ") != !tc.cfg.DisableGoRuntime {
				t.Error("Go 运行时指标与配置不符")
			}
			// 进程指标受操作系统支持范围限制，避免依赖内存或文件描述符等平台特有指标。
			if tc.cfg.DisableProcess {
				if strings.Contains(body, "\nprocess_") {
					t.Error("关闭后仍有进程指标")
				}
			} else if (runtime.GOOS == "linux" || runtime.GOOS == "darwin") && !strings.Contains(body, "\nprocess_cpu_seconds_total ") {
				t.Error("缺少进程 CPU 指标")
			}
			if tc.cfg.DisableGoRuntime && tc.cfg.DisableProcess && body != "" {
				t.Errorf("空注册表意外导出了指标：%s", body)
			}
		})
	}
}

func TestRegisterAndIsolation(t *testing.T) {
	output := captureScrapeLogs(t)
	cfg := Config{
		DisableGoRuntime: true,
		DisableProcess:   true,
	}
	first, second := newRegistry(t, cfg), newRegistry(t, cfg)
	h := first.Handler()
	opts := prometheus.CounterOpts{Name: "orders_total", Help: "Orders received."}
	counter := prometheus.NewCounter(opts)
	if err := first.Register(counter); err != nil {
		t.Fatal(err)
	}
	counter.Add(3)
	other := prometheus.NewCounter(opts)
	err := first.Register(other)
	duplicate, ok := errors.AsType[prometheus.AlreadyRegisteredError](err)
	if !ok || duplicate.ExistingCollector != counter {
		t.Fatalf("重复注册未保留原采集器：%v", err)
	}
	conflict := prometheus.NewCounter(prometheus.CounterOpts{
		Name: opts.Name,
		Help: "Different help.",
	})
	err = first.Register(conflict)
	if _, duplicate := errors.AsType[prometheus.AlreadyRegisteredError](err); err == nil || duplicate {
		t.Fatalf("不同 Help 应返回描述符冲突错误，得到 %v", err)
	}
	if err := second.Register(other); err != nil {
		t.Fatal(err)
	}
	other.Inc()
	for _, tc := range []struct {
		handler http.Handler
		want    string
	}{
		{h, "orders_total 3\n"},
		{second.Handler(), "orders_total 1\n"},
	} {
		w := scrape(tc.handler)
		if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), tc.want) {
			t.Errorf("期望 %q，实际响应 %d %s", tc.want, w.Code, w.Body)
		}
	}
	for _, c := range []prometheus.Collector{
		nil,
		(*prometheus.CounterVec)(nil),
		prometheus.CollectorFunc(nil),
	} {
		if err := first.Register(c); err == nil {
			t.Errorf("允许注册空采集器 %T", c)
		}
	}
	families, err := prometheus.DefaultGatherer.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, family := range families {
		if family.GetName() == opts.Name {
			t.Error("自定义指标泄漏到默认注册表")
		}
	}
	if _, pattern := http.DefaultServeMux.Handler(httptest.NewRequest(http.MethodGet, "/metrics", nil)); pattern != "" {
		t.Errorf("意外注册全局路由 %q", pattern)
	}
	if output.Len() != 0 {
		t.Errorf("注册错误不应记为抓取失败：%s", output)
	}
}

type invalidCollector struct{}

func (invalidCollector) Describe(chan<- *prometheus.Desc) {}

func (invalidCollector) Collect(ch chan<- prometheus.Metric) {
	ch <- prometheus.NewInvalidMetric(prometheus.NewDesc("broken", "Test", nil, nil), errors.New("采集失败"))
}

func TestScrapeFailure(t *testing.T) {
	r := newRegistry(t, Config{MaxRequestsInFlight: 1})
	if err := r.Register(invalidCollector{}); err != nil {
		t.Fatal(err)
	}
	// 失败时不能以 200 返回部分样本，之后的请求也应能取得名额。
	for range 2 {
		checkScrapeFailure(t, scrape(r.Handler()))
	}
}

func TestConcurrentScrapes(t *testing.T) {
	output := captureScrapeLogs(t)
	if r, err := New(Config{MaxRequestsInFlight: -1}); err == nil || r != nil {
		t.Fatalf("负数上限得到 (%v, %v)", r, err)
	}
	for _, tc := range []struct {
		name  string
		max   int
		limit int
	}{
		{"default", 0, 2},
		{"one", 1, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				cfg := Config{
					DisableGoRuntime:    true,
					DisableProcess:      true,
					MaxRequestsInFlight: tc.max,
				}
				r := newRegistry(t, cfg)
				release := make(chan struct{})
				gauge := prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: "blocked"}, func() float64 {
					<-release
					return 1
				})
				if err := r.Register(gauge); err != nil {
					t.Fatal(err)
				}

				// 让已接纳的请求停在采集器内，分别取 Handler，确认上限属于整个实例。
				results := make(chan int, tc.limit+1)
				for range tc.limit + 1 {
					go func() { results <- scrape(r.Handler()).Code }()
				}
				synctest.Wait()
				if len(results) != 1 || <-results != http.StatusServiceUnavailable {
					t.Error("应当只拒绝一个超限请求并返回 503")
				}
				if w := scrape(newRegistry(t, cfg).Handler()); w.Code != http.StatusOK {
					t.Error("另一注册表的抓取受到影响")
				}
				close(release)
				synctest.Wait()
				if len(results) != tc.limit {
					t.Fatalf("成功接纳的请求数 = %d，期望 %d", len(results), tc.limit)
				}
				for range tc.limit {
					if code := <-results; code != http.StatusOK {
						t.Errorf("已接纳请求状态 = %d", code)
					}
				}
				if w := scrape(r.Handler()); w.Code != http.StatusOK {
					t.Errorf("采集完成后名额未释放：%d", w.Code)
				}
				if output.Len() != 0 {
					t.Errorf("并发超限或正常抓取不应记错：%s", output)
				}
			})
		})
	}
}

func TestConcurrentRegisterUpdateAndScrape(t *testing.T) {
	r := newRegistry(t, Config{
		DisableGoRuntime: true,
		DisableProcess:   true,
	})
	h := r.Handler()
	counter := prometheus.NewCounter(prometheus.CounterOpts{
		Name: "jobs_total",
		Help: "Completed jobs.",
	})
	if err := r.Register(counter); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for range 2 {
		wg.Go(func() {
			for range 32 {
				counter.Inc()
				w := scrape(h)
				if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), "\njobs_total ") {
					t.Errorf("并发抓取失败：%d %s", w.Code, w.Body)
					return
				}
			}
		})
	}
	wg.Go(func() {
		for i := range 16 {
			gauge := prometheus.NewGauge(prometheus.GaugeOpts{Name: fmt.Sprintf("queue_%d", i)})
			if err := r.Register(gauge); err != nil {
				t.Error(err)
				return
			}
		}
	})
	wg.Wait()
	body := scrape(h).Body.String()
	if !strings.Contains(body, "\njobs_total 64\n") || !strings.Contains(body, "\nqueue_15 0\n") {
		t.Fatalf("并发注册或计数结果不完整：%s", body)
	}
}

func TestUncheckedRegistration(t *testing.T) {
	r := newRegistry(t, Config{
		DisableGoRuntime: true,
		DisableProcess:   true,
	})
	// CollectorFunc 通过采集推导描述符。没有样本时按 unchecked 采集器注册。
	empty := prometheus.CollectorFunc(func(chan<- prometheus.Metric) {})
	for range 2 {
		if err := r.Register(empty); err != nil {
			t.Fatalf("未声明描述符的采集器应允许重复注册：%v", err)
		}
	}
	if w := scrape(r.Handler()); w.Code != http.StatusOK || w.Body.Len() != 0 {
		t.Fatalf("空采集器返回 %d %q", w.Code, w.Body.String())
	}
}
