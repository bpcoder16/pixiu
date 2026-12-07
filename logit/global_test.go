package logit_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"runtime"
	"slices"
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

func TestInfoDurationOnlyAddsFieldsForTimedContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		buf := capture(t)
		ctx := logit.NewRequestScope(context.Background())
		logit.Info(ctx, "ordinary")
		time.Sleep(12 * time.Millisecond)
		ctx = logit.WithLoggerName(ctx, "")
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
		ctx := logit.WithLoggerName(logit.NewRequestScope(context.Background()), name)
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

type durationRecorder struct {
	logit.Logger
	records [][]logit.Field
}

func (r *durationRecorder) Output(_ context.Context, level logit.Level, depth int, _ string, fields ...logit.Field) {
	if level == logit.InfoLevel && depth == 1 {
		// 故意保留原切片，验证后续输出不会复用自定义 Logger 收到的字段。
		r.records = append(r.records, fields)
	}
}

func TestInfoDurationWrappedLogger(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		recorder := &durationRecorder{Logger: logit.MustNew(
			logit.OptWriter(logit.NewWriter(&bytes.Buffer{})),
			logit.OptMinLevel(logit.WarnLevel),
		)}
		old := logit.Default()
		logit.SetDefault(recorder)
		defer logit.SetDefault(old)

		scope := logit.NewRequestScope(t.Context())
		logit.AddDownstreamDurationAuto(scope, "db", 2*time.Millisecond)
		logit.AddDownstreamDurationAuto(scope, "cache", time.Millisecond)
		time.Sleep(5 * time.Millisecond)
		fields := []logit.Field{logit.Str("arg", "first")}
		logit.InfoDuration(scope, "first", fields...)
		fields[0] = logit.Str("arg", "second")
		logit.AddDownstreamDurationAuto(scope, "rpc", time.Millisecond)
		logit.InfoDuration(context.WithValue(scope, routeTestKey{}, true), "second", fields...)
		logit.InfoDuration(logit.WithoutDuration(scope), "untimed", fields...)
		fields[0] = logit.Str("arg", "changed")

		if len(recorder.records) != 3 {
			t.Fatalf("Info 关闭时三次汇总仍应调用 Output(InfoLevel, 1)，收到 %d 次", len(recorder.records))
		}
		want := [][]logit.Field{
			{
				logit.Str("arg", "first"),
				logit.Dur("cache_2_duration_ms", time.Millisecond),
				logit.Dur("db_1_duration_ms", 2*time.Millisecond),
				logit.Dur("self_duration_ms", 2*time.Millisecond),
				logit.Dur("total_duration_ms", 5*time.Millisecond),
			},
			{
				logit.Str("arg", "second"),
				logit.Dur("cache_2_duration_ms", time.Millisecond),
				logit.Dur("rpc_3_duration_ms", time.Millisecond),
				logit.Dur("db_1_duration_ms", 2*time.Millisecond),
				logit.Dur("self_duration_ms", time.Millisecond),
				logit.Dur("total_duration_ms", 5*time.Millisecond),
			},
			{logit.Str("arg", "second")},
		}
		for i, got := range recorder.records {
			if !slices.Equal(got, want[i]) {
				t.Errorf("第 %d 次汇总字段 = %v, want %v", i+1, got, want[i])
			}
		}
	})
}

func TestInfoDurationWithoutDownstream(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		buf := capture(t)
		ctx := logit.NewRequestScope(context.Background())
		time.Sleep(3 * time.Millisecond)
		logit.InfoDuration(ctx, "without downstream")
		if got := buf.String(); !strings.Contains(got, "self_duration_ms=[3.000] total_duration_ms=[3.000]") {
			t.Fatalf("没有下游时自身耗时应等于总耗时: %q", got)
		}
	})
}

func TestAddDownstreamDurationAutoRejectsInvalidPrefixes(t *testing.T) {
	ctx := logit.NewRequestScope(context.Background())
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
	ctx := logit.NewRequestScope(context.Background())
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
	ctx := logit.NewRequestScope(context.Background())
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
	const steps = 16
	buf := capture(t)
	parent := logit.NewRequestScope(t.Context())
	start := make(chan struct{})
	var wg sync.WaitGroup
	for _, id := range []string{"first", "second"} {
		scope := logit.NewRequestScope(parent, id)
		// 原始和派生上下文共享计时状态，最后一次登记后的快照一定包含全部记录。
		for _, ctx := range []context.Context{scope, context.WithValue(scope, routeTestKey{}, true)} {
			wg.Go(func() {
				<-start
				for range steps {
					logit.AddDownstreamDurationAuto(ctx, id, time.Microsecond)
					logit.InfoDuration(ctx, id)
				}
			})
		}
	}
	close(start)
	wg.Wait()

	// 写出顺序不等于快照顺序，逐行检查编号连续性，按请求分别取最大值。
	largest := make(map[string]int)
	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	if len(lines) != 4*steps {
		t.Fatalf("汇总行数 = %d，期望 %d", len(lines), 4*steps)
	}
	for _, line := range lines {
		_, msg, _ := strings.Cut(line, " msg=[")
		id := strings.TrimSuffix(msg, "]")
		if strings.Count(line, " logId=[") != 1 || !strings.Contains(line, " logId=["+id+"]") {
			t.Fatalf("请求字段串用: %q", line)
		}
		n := strings.Count(line, "_duration_ms=") - 2
		if n < 1 || !strings.Contains(line, " self_duration_ms=") || !strings.Contains(line, " total_duration_ms=") {
			t.Fatalf("耗时快照不完整: %q", line)
		}
		for i := 1; i <= n; i++ {
			if !strings.Contains(line, fmt.Sprintf(" %s_%d_duration_ms=[0.001]", id, i)) {
				t.Fatalf("请求 %s 缺少第 %d 次登记: %q", id, i, line)
			}
		}
		largest[id] = max(largest[id], n)
	}
	if largest["first"] != 2*steps || largest["second"] != 2*steps {
		t.Fatalf("并发登记丢失或串用: %v", largest)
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
