package ginx

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bpcoder16/pixiu/httpobs"
	"github.com/bpcoder16/pixiu/logit"
	"github.com/gin-gonic/gin"
)

func TestRequestObserverCompatibility(t *testing.T) {
	// 旧调用方可以将自己的具名函数类型直接赋给 Observe。
	type legacyObserver func(context.Context, RequestResult)
	var legacy legacyObserver
	_ = Config{Observe: legacy}

	synctest.Test(t, func(t *testing.T) {
		var got RequestResult
		var calls int
		var observe httpobs.Observer = func(ctx context.Context, result httpobs.RequestResult) {
			calls++
			got = result
			if id, _ := logit.LogIDFromContext(ctx); id != "trace" {
				t.Errorf("观察回调未收到请求上下文，日志 ID=%q", id)
			}
		}
		router, err := New(Config{
			DisableAccessLog: true,
			Observe:          observe,
		})
		if err != nil {
			t.Fatal(err)
		}
		router.GET("/items/:id", func(c *gin.Context) {
			time.Sleep(2 * time.Millisecond)
			c.String(http.StatusCreated, "ok")
		})
		req := httptest.NewRequest(http.MethodGet, "/items/42", nil)
		req.RemoteAddr = "192.0.2.10:1234"
		req.Header.Set(TraceHeader, "trace")
		router.ServeHTTP(httptest.NewRecorder(), req)
		want := httpobs.RequestResult{
			Method:   http.MethodGet,
			Route:    "/items/:id",
			Status:   http.StatusCreated,
			Bytes:    2,
			ClientIP: "192.0.2.10",
			Duration: 2 * time.Millisecond,
		}
		if calls != 1 || got != want {
			t.Fatalf("回调次数=%d，结果=%+v，预期=%+v", calls, got, want)
		}
	})
}

// 使用业务层包装的 Writer 检测结果读取。只检查日志内容无法发现多余的采集。
type sizeProbe struct {
	gin.ResponseWriter
	reads int
}

func (w *sizeProbe) Size() int {
	w.reads++
	return w.ResponseWriter.Size()
}

func TestSkipUnusedRequestResult(t *testing.T) {
	for _, tc := range []struct {
		name     string
		disabled bool
		level    logit.Level
	}{
		{name: "关闭访问日志", disabled: true, level: logit.InfoLevel},
		{name: "入口过滤Info", level: logit.WarnLevel},
	} {
		t.Run(tc.name, func(t *testing.T) {
			output := captureAccessLogs(t, logit.OptMinLevel(tc.level))
			router, err := New(Config{DisableAccessLog: tc.disabled})
			if err != nil {
				t.Fatal(err)
			}
			var probe sizeProbe
			router.GET("/items/:id", func(c *gin.Context) {
				probe.ResponseWriter = c.Writer
				c.Writer = &probe
				c.String(http.StatusOK, "ok")
			})
			w := httptest.NewRecorder()
			router.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/items/42", nil))
			if w.Code != http.StatusOK || w.Body.String() != "ok" || w.Header().Get(TraceHeader) == "" {
				t.Fatalf("响应或请求作用域异常，状态=%d，正文=%q，响应头=%v", w.Code, w.Body, w.Header())
			}
			if _, wrapped := probe.ResponseWriter.(*responseWriter); wrapped {
				t.Fatal("没有访问日志和观察回调时仍包装了响应 Writer")
			}
			if probe.reads != 0 || output.Len() != 0 {
				t.Fatalf("没有日志和观察回调时仍采集请求结果，Size 调用次数=%d，日志=%q", probe.reads, output)
			}
		})
	}
}

func TestNoObserverPreservesFallbackAndRecovery(t *testing.T) {
	output := captureAccessLogs(t)
	router, err := New(Config{DisableAccessLog: true})
	if err != nil {
		t.Fatal(err)
	}
	router.HandleMethodNotAllowed = true
	router.GET("/panic", func(*gin.Context) { panic("boom") })
	for _, tc := range []struct {
		method string
		path   string
		status int
		body   string
	}{
		{http.MethodGet, "/missing", http.StatusNotFound, "404 page not found"},
		{http.MethodPost, "/panic", http.StatusMethodNotAllowed, "405 method not allowed"},
		{http.MethodGet, "/panic", http.StatusInternalServerError, ""},
	} {
		w := httptest.NewRecorder()
		router.ServeHTTP(w, httptest.NewRequest(tc.method, tc.path, nil))
		if w.Code != tc.status || w.Body.String() != tc.body {
			t.Errorf("%s %s 返回 %d %q", tc.method, tc.path, w.Code, w.Body)
		}
	}
	records := accessLogRecords(t, output)
	if len(records) != 1 || records[0]["msg"] != "HTTPPanic" {
		t.Fatalf("关闭访问日志和观察回调后应保留独立异常日志，得到 %v", records)
	}
}
