package prometheusx

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/bpcoder16/pixiu/logit"
	"github.com/prometheus/client_golang/prometheus"
)

func captureScrapeLogs(t *testing.T) *bytes.Buffer {
	t.Helper()
	var output bytes.Buffer
	useScrapeLogWriter(t, &output)
	return &output
}

func useScrapeLogWriter(t *testing.T, w io.Writer) {
	t.Helper()
	logger := logit.MustNew(
		logit.OptWriter(logit.NewWriter(w)),
		logit.OptEncoder(logit.DefaultJSONEncoder),
	)
	previous := logit.Default()
	logit.SetDefault(logger)
	t.Cleanup(func() {
		logit.SetDefault(previous)
		_ = logit.Close(logger)
	})
}

func scrapeRequest(t *testing.T, encoding string) *http.Request {
	t.Helper()
	ctx := logit.WithContext(t.Context())
	logit.AddField(ctx, logit.Str("probe", "monitor"))
	req := httptest.NewRequestWithContext(ctx, http.MethodGet, "/metrics", nil)
	req.Header.Set("Accept-Encoding", encoding)
	return req
}

func checkScrapeLog(t *testing.T, output *bytes.Buffer, detail string) {
	t.Helper()
	var entry struct {
		Level string
		Msg   string
		Err   string
		Probe string
	}
	if err := json.Unmarshal(output.Bytes(), &entry); err != nil {
		t.Fatalf("期望一条抓取日志，得到 %q：%v", output, err)
	}
	if entry.Level != "ERROR" || entry.Msg != "PrometheusScrapeFailed" ||
		entry.Probe != "monitor" || !strings.Contains(entry.Err, detail) {
		t.Errorf("抓取日志缺少请求上下文或错误详情 %q：%s", detail, output)
	}
	output.Reset()
}

func checkScrapeFailure(t *testing.T, w *httptest.ResponseRecorder) {
	t.Helper()
	if w.Code != http.StatusInternalServerError || w.Body.String() != "metrics collection failed\n" {
		t.Fatalf("采集失败时响应 = %d %q", w.Code, w.Body.String())
	}
	if encoding := w.Header().Get("Content-Encoding"); encoding != "" {
		t.Errorf("纯文本错误响应保留了压缩编码 %q", encoding)
	}
}

func TestCanceledScrape(t *testing.T) {
	output := captureScrapeLogs(t)
	r := newRegistry(t, Config{MaxRequestsInFlight: 1})
	calls := 0
	gauge := prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: "calls"}, func() float64 {
		calls++
		return float64(calls)
	})
	if err := r.Register(gauge); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	w := httptest.NewRecorder()
	r.Handler().ServeHTTP(w, httptest.NewRequestWithContext(ctx, http.MethodGet, "/metrics", nil))
	if w.Code != http.StatusServiceUnavailable {
		t.Fatalf("抓取前已取消的请求返回 HTTP %d，期望 503", w.Code)
	}
	if calls != 0 || w.Body.Len() != 0 {
		t.Fatalf("已取消请求仍执行采集，调用 %d 次，写入 %d 字节", calls, w.Body.Len())
	}
	if w := scrape(r.Handler()); w.Code != http.StatusOK || calls != 1 {
		t.Fatal("取消后的正常抓取失败")
	}
	if output.Len() != 0 {
		t.Errorf("取消或正常抓取不应记错：%s", output)
	}
}

type panicCollector struct{}

func (panicCollector) Describe(chan<- *prometheus.Desc) {}

func (panicCollector) Collect(chan<- prometheus.Metric) {
	panic("private collector details")
}

func TestScrapeErrorIsolation(t *testing.T) {
	for _, tc := range []struct {
		name   string
		c      prometheus.Collector
		detail string
	}{
		{"InvalidMetric", invalidCollector{}, "采集失败"},
		{"Collect", panicCollector{}, "private collector details"},
		{"GaugeFunc", prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: "sample"}, func() float64 {
			panic("private gauge details")
		}), "private gauge details"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			output := captureScrapeLogs(t)
			r := newRegistry(t, Config{MaxRequestsInFlight: 1})
			if err := r.Register(tc.c); err != nil {
				t.Fatal(err)
			}
			for range 2 {
				w := httptest.NewRecorder()
				r.Handler().ServeHTTP(w, scrapeRequest(t, "gzip"))
				checkScrapeFailure(t, w)
				checkScrapeLog(t, output, tc.detail)
			}
		})
	}
}

type gzipResponseWriter struct {
	http.ResponseWriter
	gz *gzip.Writer
}

func (w gzipResponseWriter) Write(p []byte) (int, error) {
	return w.gz.Write(p)
}

func TestScrapeFailurePreservesOuterGzip(t *testing.T) {
	r := newRegistry(t, Config{})
	if err := r.Register(invalidCollector{}); err != nil {
		t.Fatal(err)
	}
	// 外层中间件接管压缩，传给 Handler 的请求不再协商压缩。
	rec := httptest.NewRecorder()
	rec.Header().Set("Content-Encoding", "gzip")
	w := gzipResponseWriter{ResponseWriter: rec, gz: gzip.NewWriter(rec)}
	r.Handler().ServeHTTP(w, scrapeRequest(t, "identity"))
	if err := w.gz.Close(); err != nil {
		t.Fatal(err)
	}
	if rec.Code != http.StatusInternalServerError || rec.Result().Header.Get("Content-Encoding") != "gzip" {
		t.Fatalf("错误响应未保留外层压缩编码：%v", rec.Result())
	}
	z, err := gzip.NewReader(rec.Body)
	if err != nil {
		t.Fatal(err)
	}
	defer z.Close()
	if body, err := io.ReadAll(z); err != nil || string(body) != "metrics collection failed\n" {
		t.Fatalf("解压后的错误响应 = %q，错误 %v", body, err)
	}
}

type panicScrapeLogWriter struct{ called bool }

func (w *panicScrapeLogWriter) Write([]byte) (int, error) {
	w.called = true
	panic("private logger details")
}

func TestScrapeLogPanic(t *testing.T) {
	writer := &panicScrapeLogWriter{}
	useScrapeLogWriter(t, writer)
	r := newRegistry(t, Config{})
	if err := r.Register(invalidCollector{}); err != nil {
		t.Fatal(err)
	}
	req := scrapeRequest(t, "identity")
	w := httptest.NewRecorder()
	r.Handler().ServeHTTP(w, req)
	checkScrapeFailure(t, w)
	if !writer.called {
		t.Fatal("未触发日志写入的 panic")
	}
}

func TestScrapeRecoversAfterPanic(t *testing.T) {
	r := newRegistry(t, Config{
		DisableGoRuntime:    true,
		DisableProcess:      true,
		MaxRequestsInFlight: 1,
	})
	var calls atomic.Int32
	gauge := prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: "sample"}, func() float64 {
		if calls.Add(1) == 1 {
			panic("first scrape failed")
		}
		return 1
	})
	if err := r.Register(gauge); err != nil {
		t.Fatal(err)
	}

	// 使用真实连接，确认第一次失败返回完整的 HTTP 响应，第二次仍可抓取。
	srv := httptest.NewServer(r.Handler())
	defer srv.Close()
	for _, want := range []int{http.StatusInternalServerError, http.StatusOK} {
		resp, err := srv.Client().Get(srv.URL + "/metrics")
		if err != nil {
			t.Fatal(err)
		}
		body, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil || resp.StatusCode != want {
			t.Fatalf("抓取状态 = %d，期望 %d，读取错误 = %v", resp.StatusCode, want, err)
		}
		if want == http.StatusInternalServerError && string(body) != "metrics collection failed\n" {
			t.Fatalf("意外的错误响应：%q", body)
		}
		if want == http.StatusOK && !strings.Contains(string(body), "\nsample 1\n") {
			t.Fatalf("恢复后缺少指标：%q", body)
		}
	}
}

func TestScrapeRecoversWithManyCheckedSamples(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRegistry(t, Config{
			DisableGoRuntime:    true,
			DisableProcess:      true,
			MaxRequestsInFlight: 1,
		})
		var calls atomic.Int32
		first := prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: "first"}, func() float64 {
			if calls.Add(1) == 1 {
				panic("first sample failed")
			}
			return 1
		})
		const size = 2048
		queue := prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "items"}, []string{"queue"})
		for i := range size {
			queue.WithLabelValues(strconv.Itoa(i)).Set(1)
		}
		// 固定样本集使 CollectorFunc 能推导出完整描述符。首个样本写出时 panic，
		// 剩余样本超过上游通道容量，仍须排空并释放抓取名额。
		c := prometheus.CollectorFunc(func(ch chan<- prometheus.Metric) {
			ch <- first
			queue.Collect(ch)
		})
		if err := r.Register(c); err != nil {
			t.Fatal(err)
		}
		checkScrapeFailure(t, scrape(r.Handler()))
		w := scrape(r.Handler())
		if w.Code != http.StatusOK || strings.Count(w.Body.String(), "\nitems{") != size {
			t.Fatalf("批量抓取未恢复，状态 = %d", w.Code)
		}
	})
}

type failingWriter struct {
	*httptest.ResponseRecorder
	writes int
}

func (w *failingWriter) Write(b []byte) (int, error) {
	w.writes++
	if w.writes == 1 {
		return w.ResponseRecorder.Write(b)
	}
	return 0, io.ErrClosedPipe
}

func TestScrapeWriteFailure(t *testing.T) {
	for _, encoding := range []string{"identity", "gzip"} {
		t.Run(encoding, func(t *testing.T) {
			output := captureScrapeLogs(t)
			r := newRegistry(t, Config{})
			// 明文在后续指标写出时失败，小体积的 gzip 响应在压缩收尾时失败。
			w := &failingWriter{ResponseRecorder: httptest.NewRecorder()}
			defer func() {
				if v := recover(); v != http.ErrAbortHandler {
					t.Fatalf("已开始的响应应当中断，得到 %v", v)
				}
				if w.Code != http.StatusOK || w.writes != 2 {
					t.Fatalf("状态 = %d，写入次数 = %d", w.Code, w.writes)
				}
				checkScrapeLog(t, output, io.ErrClosedPipe.Error())
			}()
			r.Handler().ServeHTTP(w, scrapeRequest(t, encoding))
		})
	}
}
