package logit

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"runtime"
	"strconv"
	"sync/atomic"
	"time"
)

const (
	// fullPanicStackMaxFrames 限制深栈展开的最大帧数，防止异常深递归导致
	// 内存放大、长时间占用写入锁或输出超大单条日志。
	fullPanicStackMaxFrames = 2048
	fullPanicStackInitPCs   = 256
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
// 普通栈沿用 runtime.Stack 输出；若当前 goroutine 中间帧被省略，则改用
// runtime.Callers 展开（上限 2048 帧）并保留 goroutine 头部与尾部信息。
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
	// runtime.Stack 会主动省略深栈的中间帧，扩大字节缓冲区也无法找回。
	if suffix, elided := cutElidedCurrentStack(stack); elided {
		stack = fullPanicStack(stack, suffix)
	}

	all := make([]Field, len(fields), len(fields)+4)
	copy(all, fields)
	all = append(all,
		Int("pid", os.Getpid()),
		Str("processStart", processStart.Local().Format("2006-01-02 15:04:05")),
		Str("panic", fmt.Sprint(recovered)),
		Field{Key: "stack", typ: panicStackType, str: string(stack)},
	)
	l.Output(ctx, FatalLevel, 1, "panic", all...)
	return nil
}

// cutElidedCurrentStack 检查 runtime.Stack 输出中当前 goroutine 是否省略了中间帧，
// 返回省略行之后的尾部切片。祖先 goroutine 的 "...additional frames elided..."
// 出现在当前栈之后，不影响当前栈的完整性。
func cutElidedCurrentStack(stack []byte) ([]byte, bool) {
	prefix, suffix, ok := bytes.Cut(stack, []byte(" frames elided...\n"))
	if !ok {
		return nil, false
	}
	line := prefix[bytes.LastIndexByte(prefix, '\n')+1:]
	digits, ok := bytes.CutPrefix(line, []byte("..."))
	if !ok || len(digits) == 0 {
		return nil, false
	}
	for _, c := range digits {
		if c < '0' || c > '9' {
			return nil, false
		}
	}
	return suffix, true
}

// extractStackTail 从 runtime.Stack 省略行之后的尾部中提取 goroutine 来源
// （created by ...）及祖先 goroutine 堆栈，并复制为独立切片以防后续覆写原缓冲。
func extractStackTail(suffix []byte) []byte {
	for len(suffix) > 0 {
		if bytes.HasPrefix(suffix, []byte("created by ")) ||
			bytes.HasPrefix(suffix, []byte("[originating from goroutine ")) {
			return bytes.Clone(suffix)
		}
		_, suffix, _ = bytes.Cut(suffix, []byte("\n"))
	}
	return nil
}

func fullPanicStack(stack, suffix []byte) []byte {
	// 先拷贝 created by 与祖先栈尾部，避免复用 stack 缓冲区时将其覆盖。
	tail := extractStackTail(suffix)

	pcs := make([]uintptr, fullPanicStackInitPCs)
	truncated := false
	for {
		// 跳过 runtime.Callers 和本函数，从 ReportPanic 开始记录。
		n := runtime.Callers(2, pcs)
		if n < len(pcs) {
			pcs = pcs[:n]
			break
		}
		if len(pcs) > fullPanicStackMaxFrames {
			pcs = pcs[:fullPanicStackMaxFrames]
			truncated = true
			break
		}
		nextCap := len(pcs) * 2
		if nextCap >= fullPanicStackMaxFrames {
			nextCap = fullPanicStackMaxFrames + 1
		}
		pcs = make([]uintptr, nextCap)
	}

	// 保留 goroutine 首行，复用原缓冲区重写调用帧。
	stack = stack[:bytes.IndexByte(stack, '\n')+1]
	frames := runtime.CallersFrames(pcs)
	for written := 0; ; {
		frame, more := frames.Next()
		stack = append(stack, frame.Function...)
		stack = append(stack, "(...)\n\t"...)
		stack = append(stack, frame.File...)
		stack = append(stack, ':')
		stack = strconv.AppendInt(stack, int64(frame.Line), 10)
		stack = append(stack, '\n')
		written++
		if !more {
			break
		}
		if written >= fullPanicStackMaxFrames {
			truncated = true
			break
		}
	}
	if truncated {
		stack = append(stack, "...additional frames truncated (limit "...)
		stack = strconv.AppendInt(stack, fullPanicStackMaxFrames, 10)
		stack = append(stack, ")...\n"...)
	}
	return append(stack, tail...)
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
