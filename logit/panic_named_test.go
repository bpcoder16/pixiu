package logit

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"testing"
	"time"
)

func capturePanicLogger(t *testing.T) *bytes.Buffer {
	t.Helper()
	buf := &bytes.Buffer{}
	SetPanicLogger(NewWriter(buf))
	t.Cleanup(func() { panicLoggerPtr.Store(nil) })
	return buf
}

func TestReportPanicMultilineStack(t *testing.T) {
	buf := capturePanicLogger(t)
	ctx := newTestContextWithLogID()

	if err := ReportPanic(ctx, "boom", Str("where", "line1\nline2"), Str("stack", "user\nvalue")); err != nil {
		t.Fatal(err)
	}

	out := buf.String()
	if !strings.HasPrefix(out, "FATAL:") {
		t.Errorf("should log at FATAL level (sync bypass): %q", out[:min(len(out), 40)])
	}
	if strings.Count(out, "\n") < 3 {
		t.Errorf("panic stack should contain physical newlines, got %d", strings.Count(out, "\n"))
	}
	if !strings.Contains(out, "panic=[boom]") {
		t.Errorf("panic value missing: %q", out)
	}
	if !strings.Contains(out, "stack=[\ngoroutine") {
		t.Errorf("stack should preserve physical newlines: %q", out)
	}
	if !strings.Contains(out, ".ReportPanic(") || !strings.Contains(out, " +0x") {
		t.Errorf("普通调用栈应保留 runtime.Stack 的函数和偏移量: %q", out)
	}
	if !strings.Contains(out, "pid=[") || !strings.Contains(out, "processStart=[") {
		t.Errorf("pid/processStart missing: %q", out)
	}
	if !strings.Contains(out, "logId=[") {
		t.Errorf("logId from ctx missing: %q", out)
	}
	if !strings.Contains(out, `where=[line1\nline2]`) || !strings.Contains(out, `stack=[user\nvalue]`) {
		t.Errorf("ordinary fields should keep text escaping: %q", out)
	}
}

type brokenPanicField struct{}

func (brokenPanicField) MarshalJSON() ([]byte, error) {
	panic("编码失败")
}

func TestRecoverAndReportIsolatesBrokenFields(t *testing.T) {
	buf := capturePanicLogger(t)
	ctx := WithContext(t.Context())
	calls := 0
	AddMeta(ctx, Str("where", "worker"))
	AddDebugField(ctx, Defer("hidden", func() Field {
		t.Fatal("不应求值调试字段")
		return Field{}
	}))
	AddField(ctx, Defer("lazy", func() Field {
		calls++
		panic("求值失败")
	}), Any("payload", brokenPanicField{}), Str("after", "ok"))

	func() {
		defer RecoverAndReport(ctx)
		panic("原始异常")
	}()

	out := buf.String()
	if calls != 1 || !strings.Contains(out, "where=[worker] lazy=[<panic in field>] payload=[<panic in field>] after=[ok]") ||
		!strings.Contains(out, "panic=[原始异常] stack=[\ngoroutine") || strings.Count(out, "FATAL:") != 1 {
		t.Fatalf("异常字段影响了原始记录，求值次数=%d，输出=%q", calls, out)
	}
}

func TestReportPanicIsolatesCallFields(t *testing.T) {
	buf := capturePanicLogger(t)
	err := ReportPanic(nil, "原始异常", Defer("body", func() Field {
		return Any("unused", brokenPanicField{})
	}))
	if err != nil || !strings.Contains(buf.String(), "body=[<panic in field>]") || !strings.Contains(buf.String(), "panic=[原始异常]") {
		t.Fatalf("调用点编码异常影响了原始记录，err=%v，输出=%q", err, buf.String())
	}
}

func TestReportPanicErrorValue(t *testing.T) {
	buf := capturePanicLogger(t)
	ctx := WithContext(context.Background())

	if err := ReportPanic(ctx, errBoom); err != nil { // 复用 encoder_json_test 的 errBoom
		t.Fatal(err)
	}

	if !strings.Contains(buf.String(), "panic=[boom]") {
		t.Errorf("error value should be stringified: %q", buf.String())
	}
}

func TestReportPanicUsesLocalTimezoneForProcessStart(t *testing.T) {
	previous := time.Local
	t.Cleanup(func() { time.Local = previous })
	buf := capturePanicLogger(t)
	startText := func() string {
		t.Helper()
		if err := ReportPanic(context.Background(), "timezone"); err != nil {
			t.Fatal(err)
		}
		_, tail, ok := strings.Cut(buf.String(), "processStart=[")
		text, _, end := strings.Cut(tail, "]")
		if !ok || !end {
			t.Fatalf("缺少进程启动时间: %s", buf.String())
		}
		buf.Reset()
		return text
	}
	const layout = "2006-01-02 15:04:05"
	started, err := time.ParseInLocation(layout, startText(), previous)
	if err != nil {
		t.Fatal(err)
	}
	_, offset := started.Zone()
	// 同步测试没有后台写入；模拟应用在启动阶段切换默认时区。
	time.Local = time.FixedZone("startup-zone", offset+45*60)
	if got, want := startText(), started.In(time.Local).Format(layout); got != want {
		t.Fatalf("进程启动时间应保留原时间点并使用当前本地时区: got %q, want %q", got, want)
	}
}

func reportPanicAtDepth(depth int) error {
	if depth == 0 {
		return ReportPanic(context.Background(), "deep")
	}
	return reportPanicAtDepth(depth - 1)
}

func panicAtDepth(depth int) {
	if depth == 0 {
		panic("deep recovered")
	}
	panicAtDepth(depth - 1)
}

func TestReportPanicDeepStack(t *testing.T) {
	buf := capturePanicLogger(t)
	const depth = 200
	_, file, line, _ := runtime.Caller(0)
	if err := reportPanicAtDepth(depth); err != nil {
		t.Fatal(err)
	}

	out := buf.String()
	if got := strings.Count(out, ".reportPanicAtDepth("); got != depth+1 {
		t.Errorf("递归帧数量 = %d，期望 %d", got, depth+1)
	}
	if strings.Contains(out, "frames elided") {
		t.Error("深调用栈仍有省略的帧")
	}
	if !strings.Contains(out, "stack=[\ngoroutine ") || !strings.Contains(out, ".ReportPanic(") || !strings.Contains(out, "testing.tRunner") {
		t.Error("深调用栈缺少 goroutine 头部、ReportPanic 或栈底的 testing.tRunner")
	}
	if !strings.Contains(out, "\ncreated by ") {
		t.Error("深调用栈应保留 created by 信息")
	}
	if want := fmt.Sprintf("%s:%d", file, line+1); !strings.Contains(out, want) {
		t.Errorf("深调用栈缺少调用位置 %s", want)
	}
}

func TestRecoverAndReportDeepStack(t *testing.T) {
	buf := capturePanicLogger(t)
	const depth = 200
	_, file, line, _ := runtime.Caller(0)
	func() {
		defer RecoverAndReport(context.Background())
		panicAtDepth(depth)
	}()

	out := buf.String()
	if !strings.Contains(out, "panic=[deep recovered]") {
		t.Fatalf("缺少原始 panic 信息: %q", out)
	}
	if got := strings.Count(out, ".panicAtDepth("); got != depth+1 {
		t.Errorf("递归帧数量 = %d，期望 %d", got, depth+1)
	}
	if strings.Contains(out, "frames elided") || strings.Contains(out, "frames truncated") {
		t.Error("200 层深栈不应省略或截断")
	}
	if !strings.Contains(out, ".RecoverAndReport(") || !strings.Contains(out, "runtime.gopanic(") || !strings.Contains(out, "\ncreated by ") {
		t.Error("缺少 RecoverAndReport、runtime.gopanic 或 created by 信息")
	}
	if want := fmt.Sprintf("%s:%d", file, line+3); !strings.Contains(out, want) {
		t.Errorf("深调用栈缺少调用位置 %s", want)
	}
}

func TestReportPanicDeepStackTruncatesAtLimit(t *testing.T) {
	buf := capturePanicLogger(t)
	const depth = fullPanicStackMaxFrames + 100
	if err := reportPanicAtDepth(depth); err != nil {
		t.Fatal(err)
	}

	out := buf.String()
	wantMarker := fmt.Sprintf("...additional frames truncated (limit %d)...\n", fullPanicStackMaxFrames)
	before, after, found := strings.Cut(out, wantMarker)
	if !found {
		t.Fatalf("超深调用栈缺少截断标记 %q", wantMarker)
	}
	if got := strings.Count(before, "(...)\n\t"); got != fullPanicStackMaxFrames {
		t.Errorf("截断后的总帧数 = %d，期望 %d", got, fullPanicStackMaxFrames)
	}
	if got := strings.Count(before, ".reportPanicAtDepth("); got == 0 || got >= fullPanicStackMaxFrames {
		t.Errorf("截断后的递归帧数量异常: %d", got)
	}
	if !strings.Contains(before, "stack=[\ngoroutine ") || !strings.Contains(before, ".ReportPanic(") {
		t.Error("超深调用栈缺少 goroutine 头部或 ReportPanic")
	}
	if !strings.Contains(after, "created by ") {
		t.Error("超深调用栈截断后仍应保留 created by 信息")
	}
}

func TestCutElidedCurrentStack(t *testing.T) {
	cases := []struct {
		name       string
		stack      string
		wantElided bool
		wantSuffix string
	}{
		{
			name:       "普通栈未省略",
			stack:      "goroutine 1 [running]:\nmain.f()\n\t/app/main.go:10 +0x1\n",
			wantElided: false,
		},
		{
			name: "仅祖先栈省略",
			stack: "goroutine 2 [running]:\nmain.f()\n\t/app/main.go:10 +0x1\n" +
				"created by main.start in goroutine 1\n\t/app/main.go:5 +0x2\n" +
				"[originating from goroutine 1]:\nmain.g()\n\t/app/main.go:2 +0x3\n" +
				"...additional frames elided...\n",
			wantElided: false,
		},
		{
			name: "当前栈省略",
			stack: "goroutine 2 [running]:\nmain.f()\n\t/app/main.go:10 +0x1\n" +
				"...104 frames elided...\n" +
				"main.outer()\n\t/app/main.go:3 +0x2\n" +
				"created by main.start in goroutine 1\n\t/app/main.go:1 +0x3\n",
			wantElided: true,
			wantSuffix: "main.outer()\n\t/app/main.go:3 +0x2\ncreated by main.start in goroutine 1\n\t/app/main.go:1 +0x3\n",
		},
		{
			name: "当前栈与祖先栈同时省略",
			stack: "goroutine 2 [running]:\nmain.f()\n\t/app/main.go:10 +0x1\n" +
				"...1 frames elided...\n" +
				"main.outer()\n\t/app/main.go:3 +0x2\n" +
				"[originating from goroutine 1]:\n...additional frames elided...\n",
			wantElided: true,
			wantSuffix: "main.outer()\n\t/app/main.go:3 +0x2\n[originating from goroutine 1]:\n...additional frames elided...\n",
		},
		{
			name:       "无省略号前缀不误判",
			stack:      "goroutine 1 [running]:\nfoo frames elided...\n",
			wantElided: false,
		},
		{
			name:       "非数字省略计数不误判",
			stack:      "goroutine 1 [running]:\n...abc frames elided...\n",
			wantElided: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			suffix, elided := cutElidedCurrentStack([]byte(tc.stack))
			if elided != tc.wantElided {
				t.Fatalf("elided = %v，期望 %v", elided, tc.wantElided)
			}
			if string(suffix) != tc.wantSuffix {
				t.Errorf("suffix = %q，期望 %q", string(suffix), tc.wantSuffix)
			}
		})
	}
}

func TestExtractStackTail(t *testing.T) {
	cases := []struct {
		name   string
		suffix string
		want   string
	}{
		{
			name:   "主 goroutine 无尾部",
			suffix: "main.main()\n\t/app/main.go:10 +0x1\n",
			want:   "",
		},
		{
			name:   "保留 created by",
			suffix: "testing.tRunner()\n\t/go/testing.go:10 +0x1\ncreated by testing.(*T).Run in goroutine 1\n\t/go/testing.go:20 +0x2\n",
			want:   "created by testing.(*T).Run in goroutine 1\n\t/go/testing.go:20 +0x2\n",
		},
		{
			name: "保留 created by 与祖先栈",
			suffix: "main.outer()\n\t/app/main.go:10 +0x1\n" +
				"created by main.spawn in goroutine 2\n\t/app/main.go:5 +0x2\n" +
				"[originating from goroutine 2]:\nmain.spawn()\n\t/app/main.go:4 +0x3\n" +
				"created by main.main in goroutine 1\n\t/app/main.go:1 +0x4\n",
			want: "created by main.spawn in goroutine 2\n\t/app/main.go:5 +0x2\n" +
				"[originating from goroutine 2]:\nmain.spawn()\n\t/app/main.go:4 +0x3\n" +
				"created by main.main in goroutine 1\n\t/app/main.go:1 +0x4\n",
		},
		{
			name: "无当前 created by 仅保留祖先栈",
			suffix: "main.outer()\n\t/app/main.go:10 +0x1\n" +
				"[originating from goroutine 2]:\nmain.spawn()\n\t/app/main.go:4 +0x3\n" +
				"created by main.main in goroutine 1\n\t/app/main.go:1 +0x4\n",
			want: "[originating from goroutine 2]:\nmain.spawn()\n\t/app/main.go:4 +0x3\n" +
				"created by main.main in goroutine 1\n\t/app/main.go:1 +0x4\n",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := extractStackTail([]byte(tc.suffix))
			if string(got) != tc.want {
				t.Errorf("tail = %q，期望 %q", string(got), tc.want)
			}
		})
	}
}

func TestSetPanicLoggerFixedConfiguration(t *testing.T) {
	w := &fatalSyncWriter{key: NewWriterKey()}
	SetPanicLogger(w)
	t.Cleanup(func() { panicLoggerPtr.Store(nil) })
	l := PanicLogger()
	if l == nil || !l.Enabled(FatalLevel) {
		t.Fatal("panic Logger 必须路由 Fatal")
	}
	for _, level := range []Level{DebugLevel, InfoLevel, WarnLevel, ErrorLevel} {
		if l.Enabled(level) {
			t.Errorf("panic Logger 不应路由 %s", level)
		}
	}
	if err := ReportPanic(context.Background(), "configured"); err != nil {
		t.Fatal(err)
	}
	if w.syncCount != 1 {
		t.Errorf("Fatal 应同步目标，次数=%d", w.syncCount)
	}
	prefix, _, _ := strings.Cut(w.buf.String(), " pid=[")
	if parts := strings.Fields(prefix); len(parts) != 2 || parts[0] != "FATAL:" {
		t.Errorf("预期无 caller 的文本前缀，得到 %q", prefix)
	}
}

func TestPanicLoggerFilterKeys(t *testing.T) {
	previous := panicLoggerPtr.Load()
	t.Cleanup(func() { panicLoggerPtr.Store(previous) })
	w := &fatalSyncWriter{key: NewWriterKey()}
	SetPanicLogger(w, "credential", "token")
	ctx := WithContext(t.Context())
	AddMeta(ctx, Str("credential", "meta-secret"))
	AddField(ctx, Str("credential", "ctx-secret"), Str("where", "worker"))
	AddField(ctx, Defer("token", func() Field {
		t.Fatal("脱敏字段不应求值")
		return Field{}
	}))

	if err := ReportPanic(ctx, "reported", Str("credential", "call-secret")); err != nil {
		t.Fatal(err)
	}
	func() {
		defer RecoverAndReport(ctx)
		panic("recovered")
	}()
	out := w.buf.String()
	if strings.Contains(out, "secret") || strings.Count(out, "credential=[***]") != 5 || strings.Count(out, "token=[***]") != 2 {
		t.Fatalf("两次输出均须脱敏所有同名字段: %q", out)
	}
	if w.syncCount != 2 || strings.Count(out, "where=[worker]") != 2 || strings.Count(out, "stack=[\ngoroutine") != 2 {
		t.Fatalf("脱敏后仍须保留普通字段、多行堆栈及同步写入: sync=%d, out=%q", w.syncCount, out)
	}
}

func TestSetPanicLoggerRejectsInvalidWriter(t *testing.T) {
	var typedNil *fatalSyncWriter
	for _, w := range []Writer{nil, typedNil, &fatalSyncWriter{}} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("SetPanicLogger(%T) 未在配置时 panic", w)
				}
			}()
			SetPanicLogger(w)
		}()
	}
}

func TestRecoverAndReport(t *testing.T) {
	buf := capturePanicLogger(t)
	ctx := WithContext(context.Background())

	func() {
		defer RecoverAndReport(ctx)
		panic("inner panic")
	}()

	// 能执行到这里说明 panic 被 recover 且进程未退出
	if !strings.Contains(buf.String(), "panic=[inner panic]") {
		t.Errorf("RecoverAndReport did not log: %q", buf.String())
	}
}

func TestRecoverAndReportNoPanic(t *testing.T) {
	buf := capturePanicLogger(t)
	ctx := WithContext(context.Background())

	func() {
		defer RecoverAndReport(ctx)
	}()
	if buf.Len() != 0 {
		t.Errorf("no panic should not log: %q", buf.String())
	}
}

func TestReportPanicWithoutLogger(t *testing.T) {
	previous := panicLoggerPtr.Swap(nil)
	t.Cleanup(func() { panicLoggerPtr.Store(previous) })

	if got := PanicLogger(); got != nil {
		t.Fatal("未配置时不应创建默认 panic Logger")
	}
	if err := ReportPanic(WithContext(context.Background()), "boom"); !errors.Is(err, ErrPanicLoggerNotConfigured) {
		t.Fatalf("ReportPanic 错误 = %v, 期望 %v", err, ErrPanicLoggerNotConfigured)
	}
	if got := PanicLogger(); got != nil {
		t.Fatal("ReportPanic 不应创建默认 panic Logger")
	}
}

func TestRecoverAndReportWithoutLoggerRepanics(t *testing.T) {
	previous := panicLoggerPtr.Swap(nil)
	t.Cleanup(func() { panicLoggerPtr.Store(previous) })
	original := errors.New("original panic")
	var recovered any
	func() {
		defer func() { recovered = recover() }()
		func() {
			defer RecoverAndReport(WithContext(context.Background()))
			panic(original)
		}()
	}()
	if recovered != original {
		t.Fatalf("重新抛出的 panic = %v, 期望原值 %v", recovered, original)
	}
}

func TestNamedLoggers(t *testing.T) {
	main := &bytes.Buffer{}
	req := &bytes.Buffer{}
	previous := Default()
	SetDefault(MustNew(OptWriter(NewWriter(main))))
	t.Cleanup(func() {
		SetDefault(previous)
		namedLoggers.Delete("request")
	})

	requestLogger := MustNew(OptWriter(NewWriter(req)))
	SetNamed("request", requestLogger)

	ctx := WithContext(context.Background())
	Named("request").Info(ctx, "to request file")
	Named("cron").Info(ctx, "cron falls back to default")
	Info(ctx, "to default")

	if !strings.Contains(req.String(), "to request file") {
		t.Errorf("named logger output: %q", req.String())
	}
	if strings.Contains(req.String(), "cron") {
		t.Error("fallback should not write to named logger")
	}
	out := main.String()
	if !strings.Contains(out, "cron falls back to default") || !strings.Contains(out, "to default") {
		t.Errorf("default fallback: %q", out)
	}
}

func TestSetNamedRejectsNilLogger(t *testing.T) {
	const name = "nil-registration"
	original := MustNew(OptWriter(NewWriter(&bytes.Buffer{})))
	SetNamed(name, original)
	t.Cleanup(func() { namedLoggers.Delete(name) })

	for _, input := range []struct {
		name   string
		logger Logger
	}{
		{name: "nil"},
		{name: "typed nil", logger: (*coreLogger)(nil)},
	} {
		t.Run(input.name, func(t *testing.T) {
			func() {
				defer func() {
					if recover() == nil {
						t.Error("nil Logger 未在注册时 panic")
					}
				}()
				SetNamed(name, input.logger)
			}()
			if got := Named(name); got != original {
				t.Errorf("无效注册改变了命名 Logger: %T", got)
			}
		})
	}
}
