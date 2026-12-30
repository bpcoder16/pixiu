//go:build !race

package logit_test

import (
	"context"
	"io"
	"testing"
	"time"

	"github.com/bpcoder16/pixiu/logit"
)

// race 模式下 sync.Pool 会随机丢弃行缓冲，重新分配的开销会干扰变参数组的分配统计。
func TestFacadeEnabledFieldsDoNotEscape(t *testing.T) {
	old := logit.Default()
	t.Cleanup(func() { logit.SetDefault(old) })
	logit.SetDefault(logit.MustNew(logit.OptWriter(logit.NewWriter(io.Discard)), logit.OptNoExit()))

	for _, tc := range enabledFacadeCalls(context.Background()) {
		t.Run(tc.name, func(t *testing.T) {
			if got := testing.AllocsPerRun(100, tc.call); got != 0 {
				t.Errorf("%s 启用级别分配 %v 次，期望 0 次", tc.name, got)
			}
		})
	}
}

func TestInfoDurationEnabledReusesLineState(t *testing.T) {
	old := logit.Default()
	t.Cleanup(func() { logit.SetDefault(old) })
	logit.SetDefault(logit.MustNew(
		logit.OptWriter(logit.NewWriter(io.Discard)),
		logit.OptEncoder(logit.DefaultJSONEncoder),
	))

	noDownstreamCtx := logit.NewRequestScope(context.Background(), "req-0")
	if got := testing.AllocsPerRun(100, func() {
		logit.InfoDuration(noDownstreamCtx, "done",
			logit.Int("status", 200),
			logit.Str("route", "/orders"),
			logit.Bool("ok", true),
		)
	}); got != 0 {
		t.Errorf("无下游 InfoDuration 分配 %v 次，期望 0 次", got)
	}

	withDownstreamCtx := logit.NewRequestScope(context.Background(), "req-5")
	for range 5 {
		logit.AddDownstreamDurationAuto(withDownstreamCtx, "db", time.Millisecond)
	}
	// 仅允许批建下游字段名的 1 次字符串分配，不应再分配汇总 []Field 切片。
	if got := testing.AllocsPerRun(100, func() {
		logit.InfoDuration(withDownstreamCtx, "done",
			logit.Int("status", 200),
			logit.Str("route", "/orders"),
			logit.Bool("ok", true),
		)
	}); got > 1 {
		t.Errorf("5 条下游 InfoDuration 分配 %v 次，期望不超过 1 次", got)
	}

	// 126 条下游加 self 和 total 恰好达到池上限，超出后只应多分配耗时切片。
	for _, tc := range []struct {
		count int
		limit float64
	}{
		{126, 1},
		{127, 2},
	} {
		ctx := logit.NewRequestScope(context.Background(), "req-many")
		for range tc.count {
			logit.AddDownstreamDurationAuto(ctx, "db", time.Millisecond)
		}
		if got := testing.AllocsPerRun(100, func() {
			logit.InfoDuration(ctx, "done")
		}); got > tc.limit {
			t.Errorf("%d 条下游 InfoDuration 分配 %v 次，期望不超过 %v 次", tc.count, got, tc.limit)
		}
	}
}
