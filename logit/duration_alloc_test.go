//go:build !race

package logit

import (
	"context"
	"io"
	"testing"
	"time"
)

// 竞态检测会随机丢弃 sync.Pool 中的对象，分配预算只在普通构建下验证。
func TestDurationSummaryAllocations(t *testing.T) {
	logger := MustNew(OptWriter(NewWriter(io.Discard)), OptEncoder(DefaultJSONEncoder))
	old := Default()
	SetDefault(logger)
	defer SetDefault(old)
	scope := NewRequestScope(context.Background(), "request")
	fields := []Field{Str("method", "GetUser")}
	// 在被测闭包内构造访问字段，防止预先分配的切片掩盖调用点逃逸。
	for name, ctx := range map[string]context.Context{
		"request": scope,
		"derived": WithLoggerName(scope, ""),
		"without": WithoutDuration(scope),
	} {
		if got := testing.AllocsPerRun(100, func() {
			buf := [4]Field{Str("method", "GetUser"), Str("route", "/"), Int("status", 200), Int("bytes", 0)}
			InfoDuration(ctx, "request", buf[:]...)
		}); got != 0 {
			t.Errorf("%s 无下游的预热汇总分配 %.0f 次，期望 0 次", name, got)
		}
	}

	// 跨过三位数编号，字段名和序号的分配次数都不应随记录条数增长。
	for range 128 {
		AddDownstreamDurationAuto(scope, "db", time.Millisecond)
	}
	if got := testing.AllocsPerRun(100, func() {
		InfoDuration(scope, "request", fields...)
	}); got > 1 {
		t.Fatalf("128 条下游记录的预热汇总分配 %.0f 次，期望不超过 1 次", got)
	}
}
