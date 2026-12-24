package prometheusx

import (
	"context"
	"fmt"
	"net/http"

	"github.com/bpcoder16/pixiu/logit"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

func newHandler(reg *prometheus.Registry, cfg Config) http.Handler {
	h := promhttp.HandlerFor(reg, promhttp.HandlerOpts{
		MaxRequestsInFlight: cfg.MaxRequestsInFlight,
		// 默认处理会将采集器错误和堆栈写入响应，改由外层统一处理。
		ErrorHandling: promhttp.PanicOnError,
	})
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		// 抓取前跳过已取消的请求，显式返回 503 以免 net/http 补发空的 200 响应。
		if req.Context().Err() != nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		out := &scrapeWriter{ResponseWriter: w}
		defer func() {
			failure := recover()
			if failure == nil {
				// promhttp 会忽略压缩流 Close 返回的写入错误。
				failure = out.writeErr
			}
			if failure == nil {
				return
			}
			logScrapeFailure(req.Context(), failure)
			if out.started {
				// 已提交的状态码无法修改，中断传输以免客户端接受部分样本。
				panic(http.ErrAbortHandler)
			}
			http.Error(w, "metrics collection failed", http.StatusInternalServerError)
		}()
		h.ServeHTTP(out, req)
	})
}

func logScrapeFailure(ctx context.Context, failure any) {
	// 日志输出异常不能覆盖原来的失败响应或阻止中断传输。
	defer func() { _ = recover() }()
	if !logit.ErrorEnabled(ctx) {
		return
	}
	err, ok := failure.(error)
	if !ok {
		err = fmt.Errorf("prometheusx: scrape panic: %v", failure)
	}
	logit.Error(ctx, "PrometheusScrapeFailed", logit.Err(err))
}

// scrapeWriter 仅跟踪响应状态和写入错误，保持指标流式输出。
type scrapeWriter struct {
	http.ResponseWriter
	started  bool
	writeErr error
}

func (w *scrapeWriter) WriteHeader(code int) {
	w.started = true
	w.ResponseWriter.WriteHeader(code)
}

func (w *scrapeWriter) Write(p []byte) (int, error) {
	w.started = true
	n, err := w.ResponseWriter.Write(p)
	if err != nil && w.writeErr == nil {
		w.writeErr = err
	}
	return n, err
}
