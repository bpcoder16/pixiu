package logit

import (
	"context"
	"errors"
	"fmt"
	"os"
	"runtime"
	"sync/atomic"
	"time"
)

var panicLoggerPtr atomic.Pointer[Logger]

// ErrPanicLoggerNotConfigured 表示尚未设置 panic 专用 Logger。
var ErrPanicLoggerNotConfigured = errors.New("logit: panic logger not configured")

// panicTextEncoder 复用文本编码器，仅让内部堆栈字段保留物理换行。
// 其他业务字段继续转义，避免同名自定义字段注入额外日志行。
type panicTextEncoder struct{ TextEncoder }

func (panicTextEncoder) AppendField(buf []byte, f Field) (out []byte) {
	if f.typ == reflectType {
		// 自定义 MarshalJSON 可能再次 panic，丢弃本字段已追加的内容后重写。
		defer func() {
			if recover() != nil {
				out = DefaultTextEncoder.AppendField(buf, Str(f.Key, "<panic in field>"))
			}
		}()
	}
	if f.typ != panicStackType {
		return DefaultTextEncoder.AppendField(buf, f)
	}
	buf = appendTextString(buf, f.Key)
	buf = append(buf, "=[\n"...)
	buf = append(buf, f.str...)
	return append(buf, "] "...)
}

// 保留惰性求值，让核心 Logger 先应用脱敏规则，且不在字段存储锁内执行回调。
func protectPanicField(f Field) Field {
	if f.typ != deferType {
		return f
	}
	return Defer(f.Key, func() (resolved Field) {
		defer func() {
			if recover() != nil {
				resolved = Str(f.Key, "<panic in field>")
			}
		}()
		return f.val.(func() Field)()
	})
}

// PanicLogger 返回 panic 专用 Logger；未调用 SetPanicLogger 时返回 nil。
func PanicLogger() Logger {
	if p := panicLoggerPtr.Load(); p != nil {
		return *p
	}
	return nil
}

// SetPanicLogger 从 Writer 构造 panic 专用 Logger(推荐使用独立 panic 文件，
// 需要轮转时由外部创建文件并通过 NewWriter 适配)。只路由 Fatal，固定文本编码、无 caller，
// 写入并尽力 Sync 后继续运行；无效 Writer 在此处 panic。
// filterKeys 按 OptFilterKeys 的规则脱敏，独立于默认和命名 Logger。
func SetPanicLogger(w Writer, filterKeys ...string) {
	if isNilInterface(w) {
		panic("logit: nil panic writer")
	}
	l := MustNew(
		OptDispatch(Target{Levels: []Level{FatalLevel}, Writer: w}),
		OptEncoder(panicTextEncoder{}),
		OptFilterKeys(filterKeys...),
		OptCaller(false),
		OptNoExit(),
	)
	panicLoggerPtr.Store(&l)
}

// ReportPanic 记录一次 panic:panic 值、保留物理换行的 goroutine 栈、
// pid 与按当前本地时区格式化的进程启动时间;以 Fatal 级别同步写入并尽力 Sync,
// 写入或 Sync 失败通过 PanicLogger 的 WriteErrorStats 观察，不承诺必然落盘。
// 未配置 panic Logger 时返回 ErrPanicLoggerNotConfigured；记录后不退出进程。
// 供 recover 处理器调用,也可用更省心的 RecoverAndReport。
func ReportPanic(ctx context.Context, recovered any, fields ...Field) error {
	l := PanicLogger()
	if l == nil {
		return ErrPanicLoggerNotConfigured
	}

	stack := make([]byte, 4096)
	for {
		n := runtime.Stack(stack, false)
		if n < len(stack) {
			stack = stack[:n]
			break
		}
		stack = make([]byte, len(stack)*2)
	}

	all := make([]Field, 0, len(fields)+4)
	eachVisible(ctx, FatalLevel, func(f Field) {
		all = append(all, protectPanicField(f))
	})
	for _, f := range fields {
		all = append(all, protectPanicField(f))
	}
	all = append(all,
		Int("pid", os.Getpid()),
		Str("processStart", processStart.Local().Format("2006-01-02 15:04:05")),
		Str("panic", fmt.Sprint(recovered)),
		Field{Key: "stack", typ: panicStackType, str: string(stack)},
	)
	// 已按原顺序收集上下文字段，避免 Output 重复读取和求值。
	l.Output(nil, FatalLevel, 1, "panic", all...)
	return nil
}

// RecoverAndReport 是 defer 用的便捷 recover 处理器:
// 未配置 panic Logger 时重新抛出原 panic，避免静默吞掉异常。
//
//	defer logit.RecoverAndReport(ctx)
func RecoverAndReport(ctx context.Context) {
	if r := recover(); r != nil {
		if err := ReportPanic(ctx, r); err != nil {
			panic(r)
		}
	}
}

// 保存时间点，避免应用启动阶段设置 time.Local 后仍输出旧时区的字符串。
var processStart = time.Now()
