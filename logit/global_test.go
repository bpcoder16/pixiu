package logit_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"runtime"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bpcoder16/pixiu/logit"
)

func TestExplicitStdoutAndStandardStreamsStayOpen(t *testing.T) {
	const helperEnv = "PIXIU_TEST_STANDARD_STREAMS"
	if os.Getenv(helperEnv) == "1" {
		logit.SetDefault(logit.MustNew(logit.OptWriter(logit.Stdout())))
		logit.Info(context.Background(), "default stdout info")
		logit.Error(context.Background(), "default stdout error")
		if err := logit.Close(logit.Default()); err != nil {
			t.Fatal(err)
		}
		if _, err := os.Stdout.WriteString("stdout still open\n"); err != nil {
			t.Fatal(err)
		}
		if err := logit.Close(logit.MustNew(logit.OptWriter(logit.Stderr()))); err != nil {
			t.Fatal(err)
		}
		if _, err := os.Stderr.WriteString("stderr still open\n"); err != nil {
			t.Fatal(err)
		}
		return
	}

	cmd := exec.Command(os.Args[0], "-test.run=^TestExplicitStdoutAndStandardStreamsStayOpen$")
	cmd.Env = append(os.Environ(), helperEnv+"=1")
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	if err := cmd.Run(); err != nil {
		t.Fatalf("子进程失败: %v; stdout=%q, stderr=%q", err, stdout.String(), stderr.String())
	}
	for _, want := range []string{"default stdout info", "default stdout error", "stdout still open"} {
		if !strings.Contains(stdout.String(), want) || strings.Contains(stderr.String(), want) {
			t.Errorf("%q 应只写入 stdout: stdout=%q, stderr=%q", want, stdout.String(), stderr.String())
		}
	}
	if !strings.Contains(stderr.String(), "stderr still open") {
		t.Errorf("标准错误输出被关闭: %q", stderr.String())
	}
}

// capture 临时替换默认 logger,并在测试结束后恢复。
func capture(t *testing.T) *bytes.Buffer {
	t.Helper()
	buf := &bytes.Buffer{}
	old := logit.Default()
	logit.SetDefault(logit.MustNew(logit.OptWriter(logit.NewWriter(buf))))
	t.Cleanup(func() { logit.SetDefault(old) })
	return buf
}

func TestFacadeBasic(t *testing.T) {
	buf := capture(t)
	ctx := logit.WithContext(context.Background())
	logit.AddMeta(ctx, logit.Str(logit.LogId, logit.NewLogID()))

	logit.Info(ctx, "user login", logit.Int("uid", 42))
	logit.Error(ctx, "query failed", logit.Str("mod", "Order"))

	out := buf.String()
	if !strings.Contains(out, "INFO") || !strings.Contains(out, "uid=[42]") {
		t.Errorf("info line: %q", out)
	}
	if !strings.Contains(out, "ERROR") {
		t.Errorf("error line missing: %q", out)
	}
}

func TestInfoDurationOnlyAddsFieldWithStart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		buf := capture(t)
		ctx := logit.WithStart(context.Background())
		logit.Info(ctx, "ordinary")
		time.Sleep(12 * time.Millisecond)
		if same := logit.WithStart(ctx); same != ctx {
			t.Fatal("重复 WithStart 应保留首次起点和原 context")
		}
		logit.AddDownstreamDurationAuto(ctx, "redis", 2*time.Millisecond)
		logit.AddDownstreamDurationAuto(context.WithValue(ctx, routeTestKey{}, true), "redis", 3*time.Millisecond)
		logit.AddDownstreamDurationAuto(ctx, "redis", 2*time.Millisecond)
		fields := make([]logit.Field, 1, 2)
		fields[0] = logit.Str("total_duration_ms", "manual")
		fields[:2][1] = logit.Str("sentinel", "keep")
		logit.InfoDuration(ctx, "measured", fields...)
		if fields[:2][1].Key != "sentinel" {
			t.Fatal("InfoDuration 不应改写调用方字段切片")
		}
		logit.InfoDuration(context.Background(), "without start")

		lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
		if len(lines) != 3 {
			t.Fatalf("日志行数 = %d, want 3: %q", len(lines), buf.String())
		}
		if strings.Contains(lines[0], "total_duration_ms=") || strings.Contains(lines[2], "total_duration_ms=") || strings.Contains(lines[2], "self_duration_ms=") {
			t.Fatalf("普通 Info 或无起点 InfoDuration 不应自动追加耗时: %q", buf.String())
		}
		want := "total_duration_ms=[manual] redis_1_duration_ms=[2.000] redis_3_duration_ms=[2.000] redis_2_duration_ms=[3.000] self_duration_ms=[5.000] total_duration_ms=[12.000]"
		if !strings.Contains(lines[1], want) {
			t.Fatalf("调用方字段与自动耗时应依次输出: %q, want %q", lines[1], want)
		}
	})
}

func TestInfoDurationUsesNamedJSONLoggerAndBusinessCaller(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var buf bytes.Buffer
		name := t.Name()
		logit.SetNamed(name, logit.MustNew(
			logit.OptWriter(logit.NewWriter(&buf)),
			logit.OptEncoder(logit.DefaultJSONEncoder),
			logit.OptCaller(true),
		))
		ctx := logit.WithLoggerName(logit.WithStart(context.Background()), name)
		logit.AddDownstreamDurationAuto(ctx, "mysql", time.Millisecond)
		logit.AddDownstreamDurationAuto(ctx, "mysql", time.Millisecond)
		time.Sleep(1500 * time.Microsecond)
		logit.InfoDuration(ctx, "measured")

		var record map[string]any
		if err := json.Unmarshal(buf.Bytes(), &record); err != nil {
			t.Fatal(err)
		}
		if got := record["total_duration_ms"]; got != 1.5 {
			t.Errorf("JSON 耗时 = %v, want 1.5", got)
		}
		for _, key := range []string{"mysql_1_duration_ms", "mysql_2_duration_ms"} {
			if got := record[key]; got != 1.0 {
				t.Errorf("JSON %s = %v, want 1.0", key, got)
			}
		}
		if got := record["self_duration_ms"]; got != -0.5 {
			t.Errorf("并行下游时 JSON 自身耗时 = %v, want -0.5", got)
		}
		caller, _ := record["caller"].(string)
		if !strings.Contains(caller, "logit/global_test.go:") {
			t.Errorf("caller 应指向业务调用点: %q", caller)
		}
	})
}

func TestInfoDurationIsolatesFieldPanic(t *testing.T) {
	buf := capture(t)
	ctx := logit.WithStart(t.Context())
	logit.AddDownstreamDurationAuto(ctx, "db", time.Millisecond)
	logit.InfoDuration(ctx, "done", logit.Defer("detail", func() logit.Field {
		panic("求值失败")
	}))
	line := buf.String()
	if !strings.Contains(line, "detail=[<panic in field>] db_1_duration_ms=[1.000] self_duration_ms=") ||
		!strings.Contains(line, "total_duration_ms=") || !strings.HasSuffix(line, "msg=[done]\n") {
		t.Fatalf("字段异常影响了耗时汇总：%q", line)
	}
}

func TestInfoDurationDisabled(t *testing.T) {
	var buf bytes.Buffer
	logger := logit.MustNew(logit.OptWriter(logit.NewWriter(&buf)), logit.OptMinLevel(logit.WarnLevel))
	old := logit.Default()
	logit.SetDefault(logger)
	defer logit.SetDefault(old)
	ctx := logit.NewRequestScope(t.Context())
	logit.AddDownstreamDurationAuto(ctx, "db", time.Millisecond)
	lazy := logit.Defer("lazy", func() logit.Field {
		t.Fatal("关闭 Info 时不应执行 Defer")
		return logit.Field{}
	})
	allocs := testing.AllocsPerRun(100, func() {
		logit.InfoDuration(ctx, "skipped", logit.Int("status", 200), lazy)
	})
	if allocs != 0 || buf.Len() != 0 {
		t.Errorf("关闭 Info 时分配 %v 次，输出 %q", allocs, buf.String())
	}
	func() {
		defer func() {
			if got := recover(); got != "logit: reserved field msg" {
				t.Errorf("关闭 Info 时保留字段校验结果 = %v", got)
			}
		}()
		logit.InfoDuration(ctx, "invalid", logit.Str("msg", "reserved"))
	}()

	if err := logit.SetMinLevel(logger, logit.InfoLevel); err != nil {
		t.Fatal(err)
	}
	logit.InfoDuration(ctx, "enabled")
	if !strings.Contains(buf.String(), "db_1_duration_ms=[1.000]") {
		t.Fatalf("重新启用后丢失了已登记的耗时: %q", buf.String())
	}

	logit.SetDefault(logit.MustNew(logit.OptDispatch(logit.Target{
		Levels: []logit.Level{logit.WarnLevel},
		Writer: logit.NewWriter(&buf),
	})))
	if got := testing.AllocsPerRun(100, func() { logit.InfoDuration(ctx, "unrouted") }); got != 0 {
		t.Errorf("Info 未配置 Writer 时仍然分配了 %v 次", got)
	}
}

type durationCaptureLogger struct {
	logit.Logger
	fields []logit.Field
}

func (l *durationCaptureLogger) Output(_ context.Context, _ logit.Level, _ int, _ string, fields ...logit.Field) {
	l.fields = fields
}

func TestInfoDurationCustomLoggerControlsFiltering(t *testing.T) {
	// 嵌入的 Logger 关闭了 Info，包装器仍可在 Output 中自行处理字段。
	logger := &durationCaptureLogger{Logger: logit.MustNew(
		logit.OptWriter(logit.NewWriter(&bytes.Buffer{})),
		logit.OptMinLevel(logit.WarnLevel),
	)}
	old := logit.Default()
	logit.SetDefault(logger)
	defer logit.SetDefault(old)
	ctx := logit.NewRequestScope(t.Context())
	logit.AddDownstreamDurationAuto(ctx, "db", time.Millisecond)
	logit.InfoDuration(ctx, "measured", logit.Str("route", "/orders"))
	if len(logger.fields) != 4 || logger.fields[0].Key != "route" || logger.fields[1].Key != "db_1_duration_ms" {
		t.Fatalf("自定义 Logger 未收到完整汇总: %v", logger.fields)
	}

	fields := []logit.Field{logit.Str("route", "/orders")}
	logit.InfoDuration(logit.WithoutDuration(ctx), "plain", fields...)
	fields[0] = logit.Str("other", "changed")
	if len(logger.fields) != 1 || logger.fields[0].Key != "route" {
		t.Fatalf("自定义 Logger 收到的字段受调用方后续修改影响: %v", logger.fields)
	}
}

type facadeCaptureLogger struct {
	logit.Logger
	level  logit.Level
	caller string
	fields []logit.Field
}

func (l *facadeCaptureLogger) Output(ctx context.Context, level logit.Level, callDepth int, msg string, fields ...logit.Field) {
	l.level = level
	l.caller = logit.CallerPath(callDepth + 1)
	l.fields = fields
	if l.Logger != nil {
		l.Logger.Output(ctx, level, callDepth+1, msg, fields...)
	}
}

type enabledFacadeCall struct {
	name  string
	level logit.Level
	call  func()
}

func enabledFacadeCalls(ctx context.Context) []enabledFacadeCall {
	return []enabledFacadeCall{
		{
			name:  "Debug",
			level: logit.DebugLevel,
			call: func() {
				logit.Debug(ctx, "msg", logit.Int("uid", 42), logit.Str("route", "/orders"), logit.Bool("ok", true))
			},
		},
		{
			name:  "Info",
			level: logit.InfoLevel,
			call: func() {
				logit.Info(ctx, "msg", logit.Int("uid", 42), logit.Str("route", "/orders"), logit.Bool("ok", true))
			},
		},
		{
			name:  "Warn",
			level: logit.WarnLevel,
			call: func() {
				logit.Warn(ctx, "msg", logit.Int("uid", 42), logit.Str("route", "/orders"), logit.Bool("ok", true))
			},
		},
		{
			name:  "Error",
			level: logit.ErrorLevel,
			call: func() {
				logit.Error(ctx, "msg", logit.Int("uid", 42), logit.Str("route", "/orders"), logit.Bool("ok", true))
			},
		},
		{
			name:  "Fatal",
			level: logit.FatalLevel,
			call: func() {
				logit.Fatal(ctx, "msg", logit.Int("uid", 42), logit.Str("route", "/orders"), logit.Bool("ok", true))
			},
		},
		{
			name:  "Output",
			level: logit.InfoLevel,
			call: func() {
				logit.Output(ctx, logit.InfoLevel, 0, "msg", logit.Int("uid", 42), logit.Str("route", "/orders"), logit.Bool("ok", true))
			},
		},
	}
}

func TestFacadeEnabledFields(t *testing.T) {
	var buf bytes.Buffer
	old := logit.Default()
	t.Cleanup(func() { logit.SetDefault(old) })
	logit.SetDefault(logit.MustNew(logit.OptWriter(logit.NewWriter(&buf)), logit.OptNoExit()))

	for _, tc := range enabledFacadeCalls(t.Context()) {
		t.Run(tc.name, func(t *testing.T) {
			buf.Reset()
			tc.call()
			got := buf.String()
			if !strings.HasPrefix(got, tc.level.String()+": ") || !strings.HasSuffix(got, " uid=[42] route=[/orders] ok=[true] msg=[msg]\n") {
				t.Errorf("%s 输出的级别或字段不正确: %q", tc.name, got)
			}
		})
	}
}

func TestFacadeFieldsDoNotEscape(t *testing.T) {
	old := logit.Default()
	t.Cleanup(func() { logit.SetDefault(old) })

	ctx := context.Background()
	var buf bytes.Buffer
	disabled := logit.MustNew(logit.OptWriter(logit.NewWriter(&buf)), logit.OptMinLevel(logit.ErrorLevel))
	logit.SetDefault(disabled)
	lazy := logit.Defer("lazy", func() logit.Field {
		t.Fatal("禁用级别不应执行 Defer")
		return logit.Field{}
	})
	for _, tc := range []struct {
		name string
		call func()
	}{
		{
			name: "Debug",
			call: func() {
				logit.Debug(ctx, "skip", logit.Int("uid", 42), lazy)
			},
		},
		{
			name: "Info",
			call: func() {
				logit.Info(ctx, "skip", logit.Int("uid", 42), lazy)
			},
		},
		{
			name: "Warn",
			call: func() {
				logit.Warn(ctx, "skip", logit.Int("uid", 42), lazy)
			},
		},
		{
			name: "Output",
			call: func() {
				logit.Output(ctx, logit.InfoLevel, 0, "skip", logit.Int("uid", 42), lazy)
			},
		},
	} {
		t.Run("disabled/"+tc.name, func(t *testing.T) {
			if got := testing.AllocsPerRun(100, tc.call); got != 0 {
				t.Errorf("%s 禁用级别分配 %v 次，期望 0 次", tc.name, got)
			}
		})
	}
	if buf.Len() != 0 {
		t.Fatalf("禁用级别不应有输出: %q", buf.String())
	}
}

func TestFacadeCustomLoggerIsolationAndCaller(t *testing.T) {
	var buf bytes.Buffer
	custom := &facadeCaptureLogger{
		Logger: logit.MustNew(
			logit.OptWriter(logit.NewWriter(&buf)),
			logit.OptCaller(true),
			logit.OptNoExit(),
		),
	}
	old := logit.Default()
	logit.SetDefault(custom)
	t.Cleanup(func() { logit.SetDefault(old) })

	ctx := context.Background()
	fields := []logit.Field{logit.Str("route", "/orders")}
	_, _, infoLine, _ := runtime.Caller(0)
	logit.Info(ctx, "custom info", fields...)
	fields[0] = logit.Str("other", "/changed")

	if len(custom.fields) != 1 || custom.fields[0] != logit.Str("route", "/orders") || custom.level != logit.InfoLevel {
		t.Fatalf("自定义 Logger 收到字段异常或受调用方后续修改影响: level=%v fields=%v", custom.level, custom.fields)
	}
	wantInfo := fmt.Sprintf("global_test.go:%d", infoLine+1)
	if !strings.Contains(custom.caller, wantInfo) || !strings.Contains(buf.String(), wantInfo) {
		t.Fatalf("自定义 Logger Info caller 不正确: custom=%q output=%q want=%q", custom.caller, buf.String(), wantInfo)
	}

	buf.Reset()
	_, _, outLine, _ := runtime.Caller(0)
	logit.Output(ctx, logit.WarnLevel, 0, "custom output", logit.Int("code", 1))
	wantOut := fmt.Sprintf("global_test.go:%d", outLine+1)
	if !strings.Contains(custom.caller, wantOut) || !strings.Contains(buf.String(), wantOut) {
		t.Fatalf("自定义 Logger Output caller 不正确: custom=%q output=%q want=%q", custom.caller, buf.String(), wantOut)
	}

	buf.Reset()
	_, _, fatalLine, _ := runtime.Caller(0)
	logit.Fatal(ctx, "custom fatal", logit.Int("code", 2))
	wantFatal := fmt.Sprintf("global_test.go:%d", fatalLine+1)
	if custom.level != logit.FatalLevel || !strings.Contains(custom.caller, wantFatal) || !strings.Contains(buf.String(), wantFatal) {
		t.Fatalf("自定义 Logger Fatal caller 不正确: level=%v custom=%q output=%q want=%q", custom.level, custom.caller, buf.String(), wantFatal)
	}
}

func TestInfoDurationWithoutDownstream(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		buf := capture(t)
		ctx := logit.WithStart(context.Background())
		time.Sleep(3 * time.Millisecond)
		logit.InfoDuration(ctx, "without downstream")
		if got := buf.String(); !strings.Contains(got, "self_duration_ms=[3.000] total_duration_ms=[3.000]") {
			t.Fatalf("没有下游时自身耗时应等于总耗时: %q", got)
		}
	})
}

func TestAddDownstreamDurationAutoRejectsInvalidPrefixes(t *testing.T) {
	ctx := logit.WithStart(context.Background())
	for _, scope := range []struct {
		name string
		ctx  context.Context
	}{{"with start", ctx}, {"without start", context.Background()}} {
		for _, prefix := range []string{"", "self", "total"} {
			t.Run(scope.name+"/"+prefix, func(t *testing.T) {
				defer func() {
					if recover() == nil {
						t.Fatal("无效 prefix 应 panic")
					}
				}()
				logit.AddDownstreamDurationAuto(scope.ctx, prefix, time.Millisecond)
			})
		}
	}
	buf := capture(t)
	logit.AddDownstreamDurationAuto(ctx, "redis", time.Millisecond)
	logit.InfoDuration(ctx, "after rejected additions")
	if got := buf.String(); strings.Count(got, "redis_1_duration_ms=") != 1 || !strings.Contains(got, "redis_1_duration_ms=[1.000]") {
		t.Fatalf("无效 prefix 不应占用自动编号: %q", got)
	}
}

func TestAddDownstreamDurationAuto(t *testing.T) {
	buf := capture(t)
	ctx := logit.WithStart(context.Background())
	logit.AddDownstreamDurationAuto(ctx, "mysql", 2*time.Millisecond)
	logit.AddDownstreamDurationAuto(ctx, "httpcall", 3*time.Millisecond)
	logit.AddDownstreamDurationAuto(ctx, "mysql", 4*time.Millisecond)
	logit.AddDownstreamDurationAuto(context.Background(), "mysql", 5*time.Millisecond)
	logit.InfoDuration(ctx, "recorded")
	for _, want := range []string{
		"mysql_1_duration_ms=[2.000]",
		"httpcall_2_duration_ms=[3.000]",
		"mysql_3_duration_ms=[4.000]",
	} {
		if !strings.Contains(buf.String(), want) {
			t.Errorf("自动编号缺少 %q: %q", want, buf.String())
		}
	}
}

func TestAddDownstreamDurationAutoConcurrent(t *testing.T) {
	buf := capture(t)
	ctx := logit.WithStart(context.Background())
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			logit.AddDownstreamDurationAuto(ctx, "mysql", time.Microsecond)
		}()
	}
	wg.Wait()
	logit.InfoDuration(ctx, "recorded")
	for i := 1; i <= 16; i++ {
		want := fmt.Sprintf("mysql_%d_duration_ms=[0.001]", i)
		if !strings.Contains(buf.String(), want) {
			t.Errorf("并发自动编号缺少 %q: %q", want, buf.String())
		}
	}
}

func TestAddDownstreamDurationAutoConcurrentSnapshot(t *testing.T) {
	buf := capture(t)
	ctx := logit.WithStart(context.Background())
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 32; i++ {
			logit.InfoDuration(ctx, "during concurrent calls")
		}
	}()
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			logit.AddDownstreamDurationAuto(ctx, "call", time.Microsecond)
		}()
	}
	wg.Wait()
	logit.InfoDuration(ctx, "after concurrent calls")
	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	if got := strings.Count(lines[len(lines)-1], "_duration_ms="); got != 34 {
		t.Fatalf("最后一行应输出 32 个下游、self 和 total，实际 %d: %q", got, lines[len(lines)-1])
	}
}

func TestFacadeCallerPointsToBusinessCall(t *testing.T) {
	buf := &bytes.Buffer{}
	old := logit.Default()
	logit.SetDefault(logit.MustNew(
		logit.OptWriter(logit.NewWriter(buf)),
		logit.OptCaller(true),
	))
	t.Cleanup(func() { logit.SetDefault(old) })

	logit.Info(context.Background(), "caller")
	out := buf.String()
	if !strings.Contains(out, "logit/global_test.go") {
		t.Fatalf("facade caller should point to business call: %q", out)
	}
	if strings.Contains(out, "logit/global.go") {
		t.Fatalf("facade caller leaked implementation frame: %q", out)
	}
}

func TestFacadeRoutesByContextName(t *testing.T) {
	defaultBuf := capture(t)
	var namedBuf bytes.Buffer
	name := t.Name()
	named := logit.MustNew(logit.OptWriter(logit.NewWriter(&namedBuf)))
	logit.SetNamed(name, named)

	ctx := logit.WithLoggerName(context.Background(), name)
	if got := logit.LoggerFromContext(ctx); got != named {
		t.Fatalf("context 选中的 Logger = %v, want %v", got, named)
	}
	logit.Info(ctx, "named info")
	logit.Warn(context.WithValue(ctx, routeTestKey{}, true), "inherited name")
	logit.Output(ctx, logit.InfoLevel, 0, "named output")

	logit.Info(context.Background(), "default info")
	logit.Info(logit.WithLoggerName(ctx, ""), "empty name")
	logit.Info(logit.WithLoggerName(ctx, name+"-missing"), "unregistered name")
	if got := logit.LoggerFromContext(nil); got != logit.Default() {
		t.Fatalf("nil context 应返回默认 Logger: %v", got)
	}
	if got := namedBuf.String(); !strings.Contains(got, "named info") || !strings.Contains(got, "inherited name") || !strings.Contains(got, "named output") || strings.Contains(got, "default info") {
		t.Fatalf("命名 Logger 输出: %q", got)
	}
	if got := defaultBuf.String(); !strings.Contains(got, "default info") || !strings.Contains(got, "empty name") || !strings.Contains(got, "unregistered name") || strings.Contains(got, "named info") {
		t.Fatalf("默认 Logger 输出: %q", got)
	}
}

type routeTestKey struct{}

func TestFacadeOutputCallerDepth(t *testing.T) {
	var buf bytes.Buffer
	name := t.Name()
	logit.SetNamed(name, logit.MustNew(logit.OptWriter(logit.NewWriter(&buf)), logit.OptCaller(true)))
	ctx := logit.WithLoggerName(context.Background(), name)
	_, _, directLine, _ := runtime.Caller(0)
	logit.Output(ctx, logit.InfoLevel, 0, "direct output")
	wrap := func() { logit.Output(ctx, logit.InfoLevel, 1, "wrapped output") }
	_, _, wrappedLine, _ := runtime.Caller(0)
	wrap()
	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	if len(lines) != 2 {
		t.Fatalf("Output 应写两条日志，实际 %d 条: %q", len(lines), buf.String())
	}
	for i, want := range []string{fmt.Sprintf("global_test.go:%d", directLine+1), fmt.Sprintf("global_test.go:%d", wrappedLine+1)} {
		line := lines[i]
		if !strings.Contains(line, want) {
			t.Errorf("第 %d 条 caller = %q, want %q", i, line, want)
		}
	}
}

func TestFacadeContextAwareEnabled(t *testing.T) {
	old := logit.Default()
	logit.SetDefault(logit.MustNew(logit.OptWriter(logit.NewWriter(&bytes.Buffer{})), logit.OptMinLevel(logit.ErrorLevel)))
	t.Cleanup(func() { logit.SetDefault(old) })
	name := t.Name()
	logit.SetNamed(name, logit.MustNew(logit.OptWriter(logit.NewWriter(&bytes.Buffer{}))))
	ctx := logit.WithLoggerName(context.Background(), name)
	checks := []struct {
		name        string
		enabled     func(context.Context) bool
		defaultWant bool
	}{
		{name: "Debug", enabled: logit.DebugEnabled},
		{name: "Info", enabled: logit.InfoEnabled},
		{name: "Warn", enabled: logit.WarnEnabled},
		{name: "Error", enabled: logit.ErrorEnabled, defaultWant: true},
	}
	for _, check := range checks {
		if got := check.enabled(context.Background()); got != check.defaultWant {
			t.Errorf("默认 Logger 的 %sEnabled = %v, want %v", check.name, got, check.defaultWant)
		}
		if got := check.enabled(ctx); !got {
			t.Errorf("命名 Logger 的 %sEnabled = false, want true", check.name)
		}
		if got := check.enabled(logit.WithLoggerName(ctx, name+"-missing")); got != check.defaultWant {
			t.Errorf("未注册命名 Logger 的 %sEnabled = %v, want %v", check.name, got, check.defaultWant)
		}
	}
	logit.SetNamed(name, logit.MustNew(logit.OptWriter(logit.NewWriter(&bytes.Buffer{})), logit.OptMinLevel(logit.FatalLevel)))
	if logit.ErrorEnabled(ctx) || !logit.LoggerFromContext(ctx).Enabled(logit.FatalLevel) {
		t.Fatal("命名 Logger 应关闭 Error,保留 Fatal")
	}
	if logit.With(logit.Str("mod", "default")).Enabled(logit.InfoLevel) {
		t.Fatal("包级 With 应基于默认 Logger")
	}
}

func TestFacadeLogIDChain(t *testing.T) {
	buf := capture(t)
	ctx := logit.WithContext(context.Background())
	id := logit.NewLogID()
	logit.AddMeta(ctx, logit.Str(logit.LogId, id))

	// 标准库派生的 context 应携带同一 logId。
	child, cancel := context.WithCancel(ctx)
	defer cancel()

	logit.Info(ctx, "in parent")
	logit.Info(child, "in child")

	if id == "" {
		t.Fatal("no logId")
	}
	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	if len(lines) != 2 {
		t.Fatalf("lines = %d", len(lines))
	}
	for _, line := range lines {
		if !strings.Contains(line, "logId=["+id+"]") {
			t.Errorf("logId %s missing in %q", id, line)
		}
	}
}

func TestFacadeWithModule(t *testing.T) {
	buf := capture(t)
	svc := logit.With(logit.Str("mod", "FinanceSettlement"))
	ctx := logit.WithContext(context.Background())

	svc.Error(ctx, "transfer failed", logit.Str("biz", "x"))

	if !strings.Contains(buf.String(), "mod=[FinanceSettlement]") {
		t.Errorf("module field missing: %q", buf.String())
	}
}

func TestFacadeEnabledGuard(t *testing.T) {
	capture(t)
	ctx := context.Background()
	if !logit.InfoEnabled(ctx) || !logit.DebugEnabled(ctx) {
		t.Error("default logger should enable all levels")
	}
	logit.SetDefault(logit.MustNew(logit.OptWriter(logit.Stderr()), logit.OptMinLevel(logit.WarnLevel)))
	if logit.InfoEnabled(ctx) {
		t.Error("info should be disabled under warn min level")
	}
}

func TestFacadeConcurrentSetDefault(t *testing.T) {
	old := logit.Default()
	t.Cleanup(func() { logit.SetDefault(old) })
	ctx := logit.WithContext(context.Background())
	const workers = 4
	buffers := make([]*lockedBuffer, workers)
	loggers := make([]logit.Logger, workers)
	for i := range loggers {
		buffers[i] = &lockedBuffer{}
		loggers[i] = logit.MustNew(logit.OptWriter(logit.NewWriter(buffers[i])))
	}
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			logit.SetDefault(loggers[n])
			logit.Info(ctx, "concurrent default", logit.Int("g", n))
		}(i)
	}
	wg.Wait()
	var logged int
	for _, buf := range buffers {
		logged += strings.Count(buf.String(), "concurrent default")
	}
	if logged != workers {
		t.Fatalf("并发替换期间写入 %d 条日志, want %d", logged, workers)
	}
}

type typedNilLogger struct{ logit.Logger }

func TestGlobalLoggerRegistrationRejectsNil(t *testing.T) {
	original := logit.Default()
	t.Cleanup(func() { logit.SetDefault(original) })
	for _, input := range []struct {
		name   string
		logger logit.Logger
	}{
		{name: "nil"},
		{name: "typed nil", logger: (*typedNilLogger)(nil)},
	} {
		t.Run(input.name, func(t *testing.T) {
			func() {
				defer func() {
					if recover() == nil {
						t.Error("nil Logger 未在注册时 panic")
					}
				}()
				logit.SetDefault(input.logger)
			}()
			if got := logit.Default(); got != original {
				t.Errorf("无效注册改变了默认 Logger: %T", got)
			}
		})
	}
}

// lockedBuffer 是并发安全的 bytes.Buffer(bytes.Buffer 不满足 Writer 并发契约)。
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}
