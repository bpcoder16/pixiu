//go:build !race

package logit_test

import (
	"context"
	"io"
	"testing"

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
