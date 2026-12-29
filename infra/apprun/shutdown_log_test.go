package apprun

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/bpcoder16/pixiu/logit"
)

func useShutdownLogger(t *testing.T, opts ...logit.Option) *bytes.Buffer {
	t.Helper()
	var output bytes.Buffer
	base := []logit.Option{logit.OptWriter(logit.NewWriter(&output))}
	logger := logit.MustNew(append(base, opts...)...)
	previous := logit.Default()
	logit.SetDefault(logger)
	t.Cleanup(func() {
		logit.SetDefault(previous)
		_ = logit.Close(logger)
	})
	return &output
}

type shutdownFormatProbe struct{ calls int }

func (e *shutdownFormatProbe) Error() string {
	e.calls++
	return "停收失败"
}

func TestShutdownLogSkipsUnusedErrorText(t *testing.T) {
	for _, tc := range []struct {
		name   string
		option logit.Option
		masked bool
	}{
		{"Info 关闭", logit.OptMinLevel(logit.WarnLevel), false},
		{"错误字段脱敏", logit.OptFilterKeys("err"), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			output := useShutdownLogger(t, tc.option)
			var m Manager
			stopErr := &shutdownFormatProbe{}
			register(t, &m, Service{
				Name:   "worker",
				Run:    func() error { return nil },
				Stop:   func() error { return stopErr },
				Wait:   func(context.Context) error { return nil },
				Cancel: func() { t.Error("已排空的服务不应被取消") },
			})
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			if err := m.Run(ctx); !errors.Is(err, stopErr) {
				t.Fatal("停机结果丢失原始错误")
			}
			if stopErr.calls != 0 {
				t.Errorf("不应调用 Error()，实际调用 %d 次", stopErr.calls)
			}
			if tc.masked {
				if !strings.Contains(output.String(), "err=[***]") {
					t.Errorf("停机日志缺少脱敏字段：%s", output)
				}
			} else if output.Len() != 0 {
				t.Errorf("Info 关闭后仍输出停机日志：%s", output)
			}
		})
	}
}

type panicShutdownWriter struct{}

func (panicShutdownWriter) Write([]byte) (int, error) {
	panic("日志写入异常")
}

func TestShutdownLogPanicPreservesDrainAndErrors(t *testing.T) {
	useShutdownLogger(t, logit.OptWriter(logit.NewWriter(panicShutdownWriter{})))
	var m Manager
	stopErr := errors.New("停收失败")
	register(t, &m, Service{
		Name:   "worker",
		Run:    func() error { return nil },
		Stop:   func() error { return stopErr },
		Wait:   func(context.Context) error { return nil },
		Cancel: func() { t.Error("日志异常不应取消已排空的服务") },
	})
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	err := m.Run(ctx)
	var p *PanicError
	if !errors.As(err, &p) || p.Service != "worker" || p.Operation != "log" || p.Value != "日志写入异常" || len(p.Stack) == 0 {
		t.Fatalf("未保留停机日志 panic 的完整信息：%v", err)
	}
	if !errors.Is(err, stopErr) || errors.Is(err, ErrShutdownTimeout) {
		t.Fatalf("停机错误丢失或误报超时：%v", err)
	}
}
