package logit

import (
	"context"
	"errors"
	"fmt"
	"os"
	"runtime"
	"strings"
	"sync/atomic"
	"time"
)

var panicLoggerPtr atomic.Pointer[Logger]

// ErrPanicLoggerNotConfigured 表示尚未设置 panic 专用 Logger。
var ErrPanicLoggerNotConfigured = errors.New("logit: panic logger not configured")

// panicTextEncoder 复用文本编码器，仅让内部堆栈字段保留物理换行。
// 其他业务字段继续转义，避免同名自定义字段注入额外日志行。
type panicTextEncoder struct{ TextEncoder }

func (panicTextEncoder) AppendField(buf []byte, f Field) []byte {
	if f.typ != panicStackType {
		return DefaultTextEncoder.AppendField(buf, f)
	}
	buf = appendTextString(buf, f.Key)
	buf = append(buf, "=[\n"...)
	buf = append(buf, f.str...)
	return append(buf, "] "...)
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

	// 让核心 Logger 统一处理上下文字段、脱敏和异常隔离，不改写调用方的切片。
	all := append(fields[:len(fields):len(fields)],
		Int("pid", os.Getpid()),
		Str("processStart", processStart.Local().Format("2006-01-02 15:04:05")),
		Str("panic", fmt.Sprint(recovered)),
		Field{Key: "stack", typ: panicStackType, str: panicStackText(string(stack))},
	)
	l.Output(ctx, FatalLevel, 1, "panic", all...)
	return nil
}

// runtime.Stack 的缓冲足够时仍会省略深栈的中间帧。仅此时重建调用帧，
// 保留运行时提供的 goroutine 头和创建者信息。
func panicStackText(stack string) string {
	if !strings.Contains(stack, " frames elided...\n") {
		return stack
	}
	pcs := make([]uintptr, 128)
	for {
		n := runtime.Callers(2, pcs) // 跳过 Callers 和本函数，从 ReportPanic 开始。
		if n < len(pcs) {
			pcs = pcs[:n]
			break
		}
		pcs = make([]uintptr, len(pcs)*2)
	}

	var out strings.Builder
	out.Grow(len(stack))
	out.WriteString(stack[:strings.IndexByte(stack, '\n')+1])
	frames := runtime.CallersFrames(pcs)
	for {
		frame, more := frames.Next()
		fmt.Fprintf(&out, "%s()\n\t%s:%d\n", frame.Function, frame.File, frame.Line)
		if !more {
			break
		}
	}
	if i := strings.Index(stack, "\ncreated by "); i >= 0 {
		out.WriteString(stack[i+1:])
	}
	return out.String()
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
