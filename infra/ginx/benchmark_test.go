package ginx

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/bpcoder16/pixiu/logit"
	"github.com/gin-gonic/gin"
)

// BenchmarkRequestObservation 使用同一条正常请求，隔离结果采集与回调本身的业务开销。
func BenchmarkRequestObservation(b *testing.B) {
	for _, tc := range []struct {
		name     string
		disabled bool
		level    logit.Level
		observe  func(context.Context, RequestResult)
	}{
		{name: "Disabled", disabled: true, level: logit.InfoLevel},
		{name: "Filtered", level: logit.WarnLevel},
		{name: "Observer", disabled: true, level: logit.InfoLevel, observe: func(context.Context, RequestResult) {}},
		{name: "AccessLog", level: logit.InfoLevel},
	} {
		b.Run(tc.name, func(b *testing.B) {
			previous := logit.Default()
			logger := logit.MustNew(
				logit.OptMinLevel(tc.level),
				logit.OptWriter(logit.NewWriter(io.Discard)),
			)
			logit.SetDefault(logger)
			b.Cleanup(func() {
				logit.SetDefault(previous)
				_ = logit.Close(logger)
			})
			router, err := New(Config{
				DisableAccessLog: tc.disabled,
				Observe:          tc.observe,
			})
			if err != nil {
				b.Fatal(err)
			}
			router.GET("/items/:id", func(c *gin.Context) {
				c.Status(http.StatusNoContent)
			})
			req := httptest.NewRequest(http.MethodGet, "/items/42", nil)
			req.Header.Set(TraceHeader, "benchmark")
			b.ReportAllocs()
			for b.Loop() {
				router.ServeHTTP(httptest.NewRecorder(), req)
			}
		})
	}
}
