package logit

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bpcoder16/pixiu/rotatefile"
)

// newTestLogger 返回写进 buf 的 logger 与 buf。
func newTestLogger(t *testing.T, opts ...Option) (Logger, *bytes.Buffer) {
	t.Helper()
	buf := &bytes.Buffer{}
	base := []Option{OptWriter(NewWriter(buf))}
	l, err := New(append(base, opts...)...)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return l, buf
}

func TestLoggerLineFormat(t *testing.T) {
	l, buf := newTestLogger(t)
	ctx := newTestContextWithLogID()

	l.Info(ctx, "user login", Int("uid", 42), Str("op", "login"))

	line := buf.String()
	if !strings.HasPrefix(line, "INFO: ") {
		t.Errorf("prefix missing: %q", line)
	}
	if !strings.Contains(line, "logId=[") {
		t.Errorf("logId from meta missing: %q", line)
	}
	if !strings.Contains(line, "uid=[42]") || !strings.Contains(line, "op=[login]") {
		t.Errorf("fields missing: %q", line)
	}
	if !strings.HasSuffix(line, "msg=[user login]\n") {
		t.Errorf("message suffix wrong: %q", line)
	}
}

func TestLoggerLevelFilter(t *testing.T) {
	l, buf := newTestLogger(t, OptMinLevel(WarnLevel))
	ctx := WithContext(context.Background())

	l.Debug(ctx, "d")
	l.Info(ctx, "i")
	l.Warn(ctx, "w")
	l.Error(ctx, "e")

	out := buf.String()
	if strings.Contains(out, "DEBUG") || strings.Contains(out, "INFO") {
		t.Errorf("filtered levels leaked: %q", out)
	}
	if !strings.Contains(out, "WARN") || !strings.Contains(out, "ERROR") {
		t.Errorf("warn/error missing: %q", out)
	}
	if l.Enabled(DebugLevel) || l.Enabled(InfoLevel) {
		t.Error("Enabled should respect minLevel")
	}
	if !l.Enabled(FatalLevel) {
		t.Error("fatal should be enabled")
	}
}

// 自定义编码器自身的 panic 应继续向外传播，行缓冲仍需归还。
type failingFieldEncoder struct{ TextEncoder }

func (e failingFieldEncoder) AppendField(buf []byte, f Field) []byte {
	if f.Key == "lazy" {
		panic("encode failed")
	}
	return e.TextEncoder.AppendField(buf, f)
}

func TestLoggerReleasesPooledFieldReferences(t *testing.T) {
	for _, panicDuringEncoding := range []bool{false, true} {
		t.Run(fmt.Sprintf("panic=%t", panicDuringEncoding), func(t *testing.T) {
			l, _ := newTestLogger(t)
			if panicDuringEncoding {
				l.(*coreLogger).encoder = failingFieldEncoder{}
			}
			var states []*lineState
			// 捕获实际分配的记录，避免依赖 sync.Pool 必须返回同一个对象。
			l.(*coreLogger).pool.New = func() any {
				state := &lineState{}
				states = append(states, state)
				return state
			}
			ctx := WithContext(context.Background())
			AddMeta(ctx, Str("meta", "request"))
			AddField(ctx, Any("payload", map[string]string{"body": "value"}))
			func() {
				defer func() {
					r := recover()
					if panicDuringEncoding && r != "encode failed" || !panicDuringEncoding && r != nil {
						t.Fatalf("编码 panic = %v", r)
					}
				}()
				l.Info(ctx, "record", Defer("lazy", func() Field {
					return Str("lazy", "resolved")
				}))
			}()
			// 后续字段较少的日志也不能留下前一次记录的尾部引用。
			l.Info(context.Background(), "smaller record", Int("n", 1))
			for _, state := range states {
				for i, field := range state.order[:cap(state.order)] {
					if field.Key != "" || field.str != "" || field.val != nil {
						t.Errorf("记录结束后第 %d 个字段仍持有引用", i)
					}
				}
			}
		})
	}
}

func TestLoggerFieldOrderAndDuplicateKeys(t *testing.T) {
	l, buf := newTestLogger(t)
	l = l.With(Str("uid", "with"))
	ctx := WithContext(context.Background())
	AddField(ctx, Str("uid", "ctx"), Str("stage", "ctx"), Str("uid", "ctx2"))
	AddMeta(ctx, Str("uid", "meta"), Str("trace", "meta"))

	l.Info(ctx, "m", Str("uid", "call"), Str("extra", "1"))

	line := buf.String()
	remaining := line
	for _, want := range []string{
		"uid=[with]", "uid=[meta]", "trace=[meta]", "uid=[ctx]",
		"stage=[ctx]", "uid=[ctx2]", "uid=[call]", "extra=[1]",
	} {
		at := strings.Index(remaining, want)
		if at < 0 {
			t.Fatalf("field %q missing or out of order: %q", want, line)
		}
		remaining = remaining[at+len(want):]
	}
	if got := strings.Count(line, "uid=["); got != 5 {
		t.Fatalf("uid count = %d, want 5: %q", got, line)
	}
}

func TestReservedFieldsRejectedByLogger(t *testing.T) {
	for _, key := range []string{levelKey, tsKey, callerKey, msgKey} {
		t.Run(key, func(t *testing.T) {
			l, buf := newTestLogger(t, OptEncoder(DefaultJSONEncoder))
			ctx := WithContext(context.Background())

			expectReservedFieldPanic(t, func() { l.With(Str(key, "wrong")) })
			expectReservedFieldPanic(t, func() {
				l.Info(ctx, "rejected", Str("safe", "value"), Str(key, "wrong"))
			})
			if buf.Len() != 0 {
				t.Errorf("保留字段不应产生部分日志: %q", buf.String())
			}
			disabled, _ := newTestLogger(t, OptMinLevel(WarnLevel))
			expectReservedFieldPanic(t, func() {
				disabled.Info(ctx, "disabled", Str(key, "wrong"))
			})
		})
	}
}

func TestLoggerAcceptsLongUnicodeFieldKeys(t *testing.T) {
	for _, key := range []string{strings.Repeat("a", 33), strings.Repeat("中", 33), strings.Repeat("🌟", 33), strings.Repeat("e\u0301", 17), strings.Repeat("x", 1024)} {
		l, buf := newTestLogger(t)
		l.With(Str(key, "with")).Info(context.Background(), "long key", Str(key, "call"))
		line := buf.String()
		first, last := strings.Index(line, key+"=[with]"), strings.Index(line, key+"=[call]")
		if strings.Count(line, key+"=[") != 2 || first < 0 || last < first {
			t.Fatalf("长字段名重复输出顺序错误: %q", line)
		}
		disabled, _ := newTestLogger(t, OptMinLevel(WarnLevel))
		disabled.Info(context.Background(), "disabled", Str(key, "accepted"))
	}
}

func TestLoggerWithPredefinedFields(t *testing.T) {
	l, buf := newTestLogger(t)
	svc := l.With(Str("mod", "OrderService"))
	ctx := WithContext(context.Background())

	svc.Info(ctx, "created", Int64("id", 7))
	l.Info(ctx, "plain")

	out := buf.String()
	if !strings.Contains(out, "mod=[OrderService]") {
		t.Errorf("With field missing: %q", out)
	}
	plainLine := strings.Split(strings.TrimSpace(out), "\n")[1]
	if strings.Contains(plainLine, "mod=[") {
		t.Errorf("With field leaked into base logger: %q", plainLine)
	}
}

func TestLoggerFieldVisibilityInLine(t *testing.T) {
	l, buf := newTestLogger(t)
	ctx := WithContext(context.Background())
	AddDebugField(ctx, Str("debugPayload", "x"))

	l.Info(ctx, "info line")
	l.Debug(ctx, "debug line")

	out := buf.String()
	infoLine := strings.Split(out, "\n")[0]
	if strings.Contains(infoLine, "debugPayload") {
		t.Errorf("debug-only field leaked into info line: %q", infoLine)
	}
	if !strings.Contains(out, "debugPayload") {
		t.Errorf("debug field should appear in debug line: %q", out)
	}
}

func TestLoggerFilterKeys(t *testing.T) {
	l, buf := newTestLogger(t, OptFilterKeys("password"))
	ctx := WithContext(context.Background())

	l.Info(ctx, "login", Str("password", "secret"), Str("user", "u"))

	line := buf.String()
	if strings.Contains(line, "secret") {
		t.Errorf("filtered value leaked: %q", line)
	}
	if !strings.Contains(line, "password=[***]") {
		t.Errorf("masked value missing: %q", line)
	}
	if !strings.Contains(line, "user=[u]") {
		t.Errorf("normal field missing: %q", line)
	}
}

func TestLoggerFilterKeysWithDuplicateFields(t *testing.T) {
	l, buf := newTestLogger(t, OptFilterKeys("password"))
	ctx := WithContext(context.Background())
	AddField(ctx, Str("password", "ctx-secret"))
	called := false

	l.Info(ctx, "login", Defer("password", func() Field {
		called = true
		return Str("password", "defer-secret")
	}), Str("password", "call-secret"))

	line := buf.String()
	if called || strings.Contains(line, "secret") {
		t.Fatalf("filtered duplicate field was evaluated or leaked: %q", line)
	}
	if got := strings.Count(line, "password=[***]"); got != 3 {
		t.Fatalf("masked duplicate count = %d, want 3: %q", got, line)
	}
}

func TestLoggerDeferLazyAndFiltered(t *testing.T) {
	l, buf := newTestLogger(t, OptMinLevel(InfoLevel))
	ctx := WithContext(context.Background())

	called := false
	l.Debug(ctx, "dropped", Defer("x", func() Field {
		called = true
		return Int("x", 1)
	})) // 级别未通过,Defer 不应求值
	if called {
		t.Error("Defer evaluated on disabled level")
	}

	l.Info(ctx, "kept", Defer("y", func() Field {
		return Str("inner", "v")
	}))
	line := buf.String()
	if !strings.Contains(line, "y=[v]") {
		t.Errorf("Defer resolved with original key: %q", line)
	}
}

func TestLoggerDeferredContextFieldCanMutateContext(t *testing.T) {
	l, buf := newTestLogger(t)
	ctx := WithContext(context.Background())
	AddField(ctx, Defer("dynamic", func() Field {
		AddField(ctx, Str("added", "from-defer"))
		return Str("ignored", "resolved")
	}))

	done := make(chan struct{})
	go func() {
		l.Info(ctx, "defer mutates context")
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Defer callback ran while context store read lock was held")
	}
	if !strings.Contains(buf.String(), "dynamic=[resolved]") {
		t.Fatalf("resolved deferred field missing: %q", buf.String())
	}
	if !slices.Contains(collectCtxFieldValues(ctx, InfoLevel), "added=from-defer") {
		t.Fatal("context mutation from Defer was lost")
	}
}

func TestLoggerResolvesEveryDeferredField(t *testing.T) {
	l, buf := newTestLogger(t)
	ctx := WithContext(context.Background())
	called := false
	AddField(ctx, Defer("same", func() Field {
		called = true
		return Str("same", "old")
	}))

	l.Info(ctx, "override", Str("same", "new"))
	if !called {
		t.Fatal("earlier deferred field should be evaluated")
	}
	line := buf.String()
	if old, next := strings.Index(line, "same=[old]"), strings.Index(line, "same=[new]"); old < 0 || next < old {
		t.Fatalf("deferred and call fields should both appear in order: %q", line)
	}
}

func TestLoggerDispatch(t *testing.T) {
	all := &bytes.Buffer{}
	wf := &bytes.Buffer{}
	l, err := New(
		OptDispatch(
			Target{Levels: []Level{DebugLevel, InfoLevel}, Writer: NewWriter(all)},
			Target{Levels: []Level{WarnLevel, ErrorLevel, FatalLevel}, Writer: NewWriter(wf)},
		),
	)
	if err != nil {
		t.Fatal(err)
	}
	ctx := WithContext(context.Background())

	l.Info(ctx, "ok")
	l.Error(ctx, "bad")

	if !strings.Contains(all.String(), "ok") || strings.Contains(all.String(), "bad") {
		t.Errorf("main file wrong: %q", all.String())
	}
	if !strings.Contains(wf.String(), "bad") || strings.Contains(wf.String(), "ok") {
		t.Errorf("wf file wrong: %q", wf.String())
	}
}

func TestLoggerDispatchRejectsConflictingWriters(t *testing.T) {
	closes := 0
	first := &countedStatsWriter{key: NewWriterKey(), closes: &closes}
	second := &countedStatsWriter{key: NewWriterKey(), closes: &closes}
	l, err := New(OptDispatch(
		Target{Levels: []Level{InfoLevel, ErrorLevel}, Writer: first},
		Target{Levels: []Level{WarnLevel, ErrorLevel}, Writer: second},
	))
	if l != nil || err == nil || !strings.Contains(err.Error(), ErrorLevel.String()) {
		t.Fatalf("路由冲突时应返回 nil Logger 和包含 ERROR 的错误，得到 %T, %v", l, err)
	}
	if closes != 0 {
		t.Fatalf("构造失败时关闭了调用方的 Writer %d 次", closes)
	}
}

func TestLoggerDispatchAcceptsRepeatedWriterKey(t *testing.T) {
	var out bytes.Buffer
	// 值副本共享底层 Writer 和标识，动态值本身不可比较。
	type writerCopy struct {
		Writer
		state []byte
	}
	w := writerCopy{Writer: NewWriter(&out)}
	l := MustNew(OptDispatch(
		Target{Levels: []Level{ErrorLevel, ErrorLevel}, Writer: w},
		Target{Levels: []Level{ErrorLevel}, Writer: w},
	))
	l.Error(context.Background(), "重复路由")
	if got := strings.Count(out.String(), "重复路由"); got != 1 {
		t.Fatalf("重复登记的级别写入了 %d 次", got)
	}
}

func TestLoggerCaller(t *testing.T) {
	l, buf := newTestLogger(t, OptCaller(true))
	ctx := WithContext(context.Background())
	l.Info(ctx, "with caller")

	if !strings.Contains(buf.String(), "logit/logger_test.go") {
		t.Errorf("caller missing: %q", buf.String())
	}
	if strings.Contains(buf.String(), moduleRoot) {
		t.Errorf("caller should be relative to module root: %q", buf.String())
	}
}

func TestFatalWritesThenExits(t *testing.T) {
	l, buf := newTestLogger(t)
	cl := l.(*coreLogger)
	code := -1
	cl.exit = func(c int) { code = c }

	ctx := WithContext(context.Background())
	l.Fatal(ctx, "fatal!", Int("code", 3))

	if !strings.Contains(buf.String(), "FATAL") || !strings.Contains(buf.String(), "fatal!") {
		t.Errorf("fatal line wrong: %q", buf.String())
	}
	if code != 1 {
		t.Errorf("exit code = %d, want 1", code)
	}
}

type fatalSyncWriter struct {
	buf       bytes.Buffer
	syncCount int
	syncErr   error
	key       WriterKey
}

func (w *fatalSyncWriter) Write(p []byte) (int, error) { return w.buf.Write(p) }
func (w *fatalSyncWriter) Close() error                { return nil }
func (w *fatalSyncWriter) WriterKey() WriterKey        { return w.key }
func (w *fatalSyncWriter) Sync() error {
	w.syncCount++
	return w.syncErr
}

func TestFatalSyncsBeforeExit(t *testing.T) {
	w := &fatalSyncWriter{key: NewWriterKey()}
	l := MustNew(OptWriter(w)).(*coreLogger)
	exited := false
	l.exit = func(code int) {
		exited = true
		if code != 1 || w.syncCount != 1 || !strings.Contains(w.buf.String(), "body=[<panic in field>] msg=[fatal!]") {
			t.Errorf("exit before durable write: code=%d syncs=%d line=%q", code, w.syncCount, w.buf.String())
		}
	}
	l.Fatal(context.Background(), "fatal!", Any("body", brokenPanicField{}))
	if !exited {
		t.Fatal("字段异常导致 Fatal 未退出")
	}
}

func TestFatalSyncErrorIsObserved(t *testing.T) {
	want := errors.New("sync failed")
	w := &fatalSyncWriter{syncErr: want, key: NewWriterKey()}
	var callbackErr error
	l := MustNew(OptWriter(w), OptNoExit(), OptOnWriteError(func(err error) {
		callbackErr = err
	})).(*coreLogger)
	l.Fatal(WithContext(context.Background()), "fatal!")
	if w.syncCount != 1 || l.WriteErrors() != 1 || !errors.Is(l.LastWriteError(), want) {
		t.Fatalf("sync failure not tracked: syncs=%d errors=%d last=%v", w.syncCount, l.WriteErrors(), l.LastWriteError())
	}
	if !errors.Is(callbackErr, want) {
		t.Fatalf("sync failure callback = %v, want %v", callbackErr, want)
	}
}

func TestOnWriteErrorSerializesAcrossWithLoggers(t *testing.T) {
	const calls = 64
	want := errors.New("write failed")
	closes := 0
	w := &countedStatsWriter{key: NewWriterKey(), writeErr: want, closes: &closes}
	var active atomic.Int32
	delivered := 0 // 回调内的普通变量应可安全累加。
	var overlapped atomic.Bool
	l := MustNew(OptWriter(w), OptOnWriteError(func(err error) {
		if !errors.Is(err, want) {
			t.Errorf("callback error = %v, want %v", err, want)
		}
		if active.Add(1) != 1 {
			overlapped.Store(true)
		}
		// 延长回调执行时间，使并发写入时的重叠可稳定观察。
		time.Sleep(time.Millisecond)
		delivered++
		active.Add(-1)
	}))
	child := l.With(Str("mod", "child"))
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < calls; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			if i%2 == 0 {
				l.Info(context.Background(), "root")
			} else {
				child.Info(context.Background(), "child")
			}
		}(i)
	}
	close(start)
	wg.Wait()
	if overlapped.Load() {
		t.Error("write error callbacks overlapped")
	}
	if got := delivered; got != calls {
		t.Errorf("callback calls = %d, want %d", got, calls)
	}
	if got := l.(WriteErrorStats).WriteErrors(); got != calls {
		t.Errorf("write errors = %d, want %d", got, calls)
	}
	if err := Close(l); err != nil {
		t.Fatal(err)
	}
}

func TestFatalExitsWithoutFatalTarget(t *testing.T) {
	buf := &bytes.Buffer{}
	l := MustNew(OptDispatch(Target{
		Levels: []Level{InfoLevel},
		Writer: NewWriter(buf),
	}))
	cl := l.(*coreLogger)
	code := -1
	cl.exit = func(c int) { code = c }

	l.Fatal(context.Background(), "fatal without route")

	if code != 1 {
		t.Fatalf("exit code = %d, want 1", code)
	}
	if buf.Len() != 0 {
		t.Fatalf("unrouted Fatal unexpectedly wrote %q", buf.String())
	}
}

func TestNewValidation(t *testing.T) {
	if _, err := New(); err == nil {
		t.Error("no target should fail")
	}
	if _, err := New(OptDispatch(Target{Levels: []Level{InfoLevel}})); err == nil {
		t.Error("nil writer should fail")
	}
	if _, err := New(OptDispatch(Target{Writer: NewWriter(&bytes.Buffer{})})); err == nil {
		t.Error("empty levels should fail")
	}
	if _, err := New(OptDispatch(Target{Levels: []Level{AllLevels}, Writer: NewWriter(&bytes.Buffer{})})); err == nil {
		t.Error("multi-bit level should fail")
	}
	if _, err := New(OptMinLevel(UnknownLevel), OptWriter(NewWriter(&bytes.Buffer{}))); err == nil {
		t.Error("unknown minimum level should fail")
	}
	if _, err := New(OptMinLevel(AllLevels), OptWriter(NewWriter(&bytes.Buffer{}))); err == nil {
		t.Error("multi-bit minimum level should fail")
	}
}

func TestOptEncoderPanicsOnNil(t *testing.T) {
	var typedNil *JSONEncoder
	for _, enc := range []Encoder{nil, typedNil} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("OptEncoder(%T) 未在调用时 panic", enc)
				}
			}()
			_ = OptEncoder(enc)
		}()
	}
}

func TestRuntimeMinLevelSharedWithChild(t *testing.T) {
	l, _ := newTestLogger(t)
	child := l.With(Str("mod", "child"))

	if err := SetMinLevel(l, ErrorLevel); err != nil {
		t.Fatalf("SetMinLevel: %v", err)
	}
	if l.Enabled(InfoLevel) || child.Enabled(WarnLevel) {
		t.Fatal("runtime minimum level was not applied to parent and child")
	}
	if !l.Enabled(ErrorLevel) || !child.Enabled(FatalLevel) {
		t.Fatal("enabled levels above runtime minimum were lost")
	}
	controller := l.(LevelController)
	if got := controller.MinLevel(); got != ErrorLevel {
		t.Fatalf("MinLevel = %v, want ERROR", got)
	}
	if err := controller.SetMinLevel(AllLevels); err == nil {
		t.Fatal("invalid runtime minimum level must fail")
	}
	if got := controller.MinLevel(); got != ErrorLevel {
		t.Fatalf("invalid update changed MinLevel to %v", got)
	}
}

type uncomparableWriter struct {
	state  []byte
	closes *int
	key    WriterKey
}

func (uncomparableWriter) Write(p []byte) (int, error) { return len(p), nil }
func (w uncomparableWriter) WriterKey() WriterKey      { return w.key }
func (w uncomparableWriter) Close() error {
	*w.closes++
	return nil
}

func TestCloseAcceptsUncomparableWriter(t *testing.T) {
	closes := 0
	w := uncomparableWriter{state: []byte("state"), closes: &closes, key: NewWriterKey()}
	l := MustNew(OptDispatch(
		Target{Levels: []Level{InfoLevel}, Writer: w},
		Target{Levels: []Level{ErrorLevel}, Writer: w},
	))
	if err := Close(l); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if closes != 1 {
		t.Fatalf("close calls = %d, want 1", closes)
	}
}

type interfaceFieldWriter struct {
	state  any
	closes *int
	key    WriterKey
}

func (interfaceFieldWriter) Write(p []byte) (int, error) { return len(p), nil }
func (w interfaceFieldWriter) WriterKey() WriterKey      { return w.key }
func (w interfaceFieldWriter) Close() error {
	*w.closes++
	return nil
}

func TestCloseAcceptsComparableTypeWithUncomparableValue(t *testing.T) {
	closes := 0
	w := interfaceFieldWriter{state: []byte("state"), closes: &closes, key: NewWriterKey()}
	l := MustNew(OptWriter(w))
	if err := Close(l); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if closes != 1 {
		t.Fatalf("close calls = %d, want 1", closes)
	}
}

type customCloseLogger struct {
	Logger
	closeErr error
	closed   bool
}

func (l *customCloseLogger) Close() error {
	l.closed = true
	return l.closeErr
}

func TestCloseCustomLogger(t *testing.T) {
	base := MustNew(OptWriter(NewWriter(&bytes.Buffer{})))
	wantErr := errors.New("custom close failed")
	custom := &customCloseLogger{Logger: base, closeErr: wantErr}
	if err := Close(custom); !errors.Is(err, wantErr) || !custom.closed {
		t.Fatalf("Close(custom) = %v, called = %v", err, custom.closed)
	}
	withoutClose := &struct{ Logger }{Logger: base}
	if err := Close(withoutClose); !errors.Is(err, ErrLoggerCloseUnsupported) {
		t.Fatalf("Close 对不支持关闭的自定义 Logger 返回 %v", err)
	}
	if err := Close(nil); !errors.Is(err, ErrLoggerCloseUnsupported) {
		t.Fatalf("Close(nil) 返回 %v", err)
	}
}

func TestNewRejectsZeroWriterKey(t *testing.T) {
	w := uncomparableWriter{state: []byte("state"), closes: new(int)}
	if _, err := New(OptWriter(w)); err == nil {
		t.Fatal("New accepted Writer with zero WriterKey")
	}
}

func TestNewRejectsTypedNilWriter(t *testing.T) {
	var w *fatalSyncWriter
	if _, err := New(OptWriter(w)); err == nil {
		t.Fatal("New accepted typed nil Writer")
	}
}

func TestNewWriterKeysAreStableAndDistinct(t *testing.T) {
	first := NewWriter(&bytes.Buffer{})
	second := NewWriter(&bytes.Buffer{})
	if first.WriterKey() == (WriterKey{}) || second.WriterKey() == (WriterKey{}) {
		t.Fatal("NewWriter returned zero key")
	}
	if first.WriterKey() == second.WriterKey() {
		t.Fatal("different Writers share one key")
	}
}

type countedStatsWriter struct {
	key      WriterKey
	err      error
	writeErr error
	closes   *int
}

func (w *countedStatsWriter) Write(p []byte) (int, error) { return len(p), w.writeErr }
func (w *countedStatsWriter) WriterKey() WriterKey        { return w.key }
func (w countedStatsWriter) Close() error {
	*w.closes++
	return nil
}
func (countedStatsWriter) WriteErrors() int64 { return 3 }
func (w countedStatsWriter) LastWriteError() error {
	return w.err
}

func TestLoggerIgnoresSharedWriterStats(t *testing.T) {
	closes := 0
	writerErr := errors.New("writer's prior error")
	writeErr := errors.New("current write failed")
	w := &countedStatsWriter{key: NewWriterKey(), err: writerErr, closes: &closes}
	l := MustNew(OptDispatch(
		Target{Levels: []Level{InfoLevel}, Writer: w},
		Target{Levels: []Level{ErrorLevel}, Writer: w},
	))
	stats := l.(WriteErrorStats)
	l.Info(context.Background(), "successful write")
	if got := stats.WriteErrors(); got != 0 || stats.LastWriteError() != nil {
		t.Fatalf("Writer's own stats leaked into Logger: count=%d, last=%v", got, stats.LastWriteError())
	}
	w.writeErr = writeErr
	l.Info(context.Background(), "failed info")
	l.Error(context.Background(), "failed error")
	if got := stats.WriteErrors(); got != 2 {
		t.Fatalf("WriteErrors = %d, want 2", got)
	}
	if got := stats.LastWriteError(); !errors.Is(got, writeErr) {
		t.Fatalf("LastWriteError = %v, want %v", got, writeErr)
	}
	if err := Close(l); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if closes != 1 {
		t.Fatalf("close calls = %d, want 1", closes)
	}
}

func TestCloseSharedRotateWriterOnce(t *testing.T) {
	f, err := rotatefile.New(filepath.Join(t.TempDir(), "app.log"))
	if err != nil {
		t.Fatalf("rotatefile.New: %v", err)
	}
	w := NewWriter(f)
	t.Cleanup(func() { _ = w.Close() })
	l := MustNew(OptDispatch(
		Target{Levels: []Level{InfoLevel}, Writer: w},
		Target{Levels: []Level{ErrorLevel}, Writer: w},
	))
	if err := Close(l); err != nil {
		t.Fatalf("shared rotate Writer was closed more than once: %v", err)
	}
}

func TestOptFileNameOverriddenDoesNotOpenFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "unused.log")
	buf := &bytes.Buffer{}
	l, err := New(OptFileName(path), OptWriter(NewWriter(buf)))
	if err != nil {
		t.Fatal(err)
	}
	l.Info(context.Background(), "final writer")
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("overridden OptFileName should not create a file, stat err = %v", err)
	}
}

func TestLoggerManyFieldsPreserveDuplicateKeys(t *testing.T) {
	l, buf := newTestLogger(t)
	const count = 130
	fields := make([]Field, 0, count+1)
	for i := 0; i < count; i++ {
		fields = append(fields, Int(fmt.Sprintf("k%03d", i), i))
	}
	key := fmt.Sprintf("k%03d", count-1)
	fields = append(fields, Int(key, 999))

	l.Info(context.Background(), "many fields", fields...)
	line := buf.String()
	if got := strings.Count(line, key+"=["); got != 2 {
		t.Fatalf("duplicate key count = %d, want 2: %q", got, line)
	}
	if first, last := strings.Index(line, key+"=[129]"), strings.Index(line, key+"=[999]"); first < 0 || last < first {
		t.Fatalf("duplicate key order is wrong: %q", line)
	}
}

func TestLoggerLongPrefixKeysPreserveDuplicates(t *testing.T) {
	for _, prefix := range []string{strings.Repeat("shared-prefix-", 3), strings.Repeat("shared", 170)} {
		l, buf := newTestLogger(t)
		const count = 32
		fields := make([]Field, 0, count+1)
		for i := 0; i < count; i++ {
			fields = append(fields, Int(fmt.Sprintf("%sk%02d", prefix, i), i))
		}
		fields = append(fields, Int(prefix+"k00", 999))

		l.Info(context.Background(), "same prefix", fields...)
		line := buf.String()
		for i := 0; i < count; i++ {
			key := fmt.Sprintf("%sk%02d", prefix, i)
			want := 1
			if i == 0 {
				want = 2
			}
			if got := strings.Count(line, key+"=["); got != want {
				t.Fatalf("key %q count = %d, want %d: %q", key, got, want, line)
			}
		}
		if !strings.Contains(line, prefix+"k00=[0]") || !strings.Contains(line, prefix+"k00=[999]") {
			t.Fatalf("duplicate key values missing: %q", line)
		}
		if strings.Index(line, prefix+"k00=[999]") < strings.Index(line, prefix+"k31=[31]") {
			t.Fatalf("duplicate key should remain at the end: %q", line)
		}
	}
}

func TestLoggerSimilarLongKeysRemainDistinct(t *testing.T) {
	l, buf := newTestLogger(t)
	base := strings.Repeat("x", 1024)
	first := base[:100] + "a" + base[101:]
	second := base[:100] + "b" + base[101:]
	l.Info(context.Background(), "long keys", Int(first, 1), Int(second, 2), Int(first, 3))
	line := buf.String()
	if strings.Count(line, first+"=[") != 2 || !strings.Contains(line, first+"=[1]") || !strings.Contains(line, first+"=[3]") {
		t.Fatalf("第一个长字段名的重复输出错误: %q", line)
	}
	if strings.Count(line, second+"=[") != 1 || !strings.Contains(line, second+"=[2]") {
		t.Fatalf("相似长字段名未正确输出: %q", line)
	}
}

func TestOpenFileWrites(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "sub", "app.log")
	l := MustNew(OptFileName(path))
	ctx := WithContext(context.Background())
	l.Info(ctx, "file log")
	if err := Close(l); err != nil {
		t.Fatalf("Close: %v", err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(data), "file log") {
		t.Errorf("file content: %q", data)
	}
}

func TestOutputCallDepth(t *testing.T) {
	l, buf := newTestLogger(t, OptCaller(true))
	ctx := WithContext(context.Background())

	wrap := func() {
		l.Output(ctx, InfoLevel, 1, "wrapped") // 0 = wrap 自己
	}
	wrap()
	if !strings.Contains(buf.String(), "logger_test.go") {
		t.Errorf("callDepth resolution wrong: %q", buf.String())
	}
}

// lockedBuffer 是并发安全的 bytes.Buffer,用于并发测试。
// (生产 writer 契约:单次 Write 并发安全,如 O_APPEND 文件;bytes.Buffer 不满足。)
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

func TestLoggerConcurrent(t *testing.T) {
	buf := &lockedBuffer{}
	l := MustNew(OptWriter(NewWriter(buf)))
	ctx := newTestContextWithLogID()
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				l.Info(ctx, "concurrent", Int("g", n), Int("j", j))
			}
		}(i)
	}
	wg.Wait()
	if got := strings.Count(buf.String(), "\n"); got != 800 {
		t.Errorf("lines = %d, want 800", got)
	}
}

func TestOptFileNameError(t *testing.T) {
	// 无权限路径 → New 应返回错误,而不是构造成功后静默丢日志
	if _, err := New(OptFileName("/proc/definitely-not-writable/log.txt")); err == nil {
		t.Error("unwritable path should fail New")
	}
}

// TestRequestResponseLargeBodies 覆盖典型的业务访问日志形态:
// 11 个 key + KB 级 reqBody/response 全量记录。
func TestRequestResponseLargeBodies(t *testing.T) {
	reqBody := strings.Repeat(`{"orderId":10086,"items":[{"skuId":1,"cnt":2,"price":"12.50"},{"skuId":7,"cnt":1,"price":"99.00"}],"address":{"province":"GD","city":"SZ","detail":"tech-park-south-5-801"},"remark":"weekend-delivery","couponIds":[1001,1002]}`, 3)
	respBody := strings.Repeat(`{"code":0,"msg":"ok","data":{"status":"PAID","payTime":"2026-09-15 10:00:00","amount":"124.00","discounts":[{"type":"coupon","amount":"10.00"}],"traceNo":"20260915100012345678"}}`, 4)

	buf := &bytes.Buffer{}
	l := MustNew(OptEncoder(DefaultJSONEncoder), OptWriter(NewWriter(buf)), OptFilterKeys("password"))
	ctx := newTestContextWithLogID()
	AddField(ctx, Str("userId", "u_10086"))

	l.Info(ctx, "http access",
		Dur("costTime", 15*time.Millisecond),
		Str("clientIP", "10.20.30.40"),
		Str("method", "POST"),
		Str("uri", "/api/v1/app/order/create"),
		Str("password", "secret"),
		Str("reqBody", reqBody),
		Str("response", respBody),
		Int("statusCode", 200),
	)

	line := buf.String()
	if !json.Valid([]byte(line)) {
		t.Fatalf("invalid JSON for large bodies: %d bytes", len(line))
	}
	var m map[string]any
	if err := json.Unmarshal([]byte(line), &m); err != nil {
		t.Fatal(err)
	}
	if m["reqBody"] != reqBody || m["response"] != respBody {
		t.Errorf("large bodies corrupted: req=%d resp=%d bytes", len(m["reqBody"].(string)), len(m["response"].(string)))
	}
	if m["password"] != "***" {
		t.Errorf("mask failed: %v", m["password"])
	}
	if m["statusCode"] != float64(200) || m["userId"] != "u_10086" || m[LogId] == nil {
		t.Errorf("fields wrong: %v", m)
	}
}

// TestLargeLineSynchronousWrite 验证 KB 级行在同步 Writer 中不撕裂。
func TestLargeLineSynchronousWrite(t *testing.T) {
	big := strings.Repeat(`{"k":"中文备注与payload混合内容abcdefg"}`, 80) // ~3KB
	buf := &lockedBuffer{}
	l := MustNew(OptWriter(NewWriter(buf)))
	ctx := WithContext(context.Background())

	for i := 0; i < 5; i++ {
		l.Info(ctx, "big line", Int("i", i), Str("body", big))
	}
	if err := Close(l); err != nil {
		t.Fatal(err)
	}

	out := buf.String()
	if got := strings.Count(out, "\n"); got != 5 {
		t.Errorf("lines = %d, want 5", got)
	}
	for i := 0; i < 5; i++ {
		marker := fmt.Sprintf("i=[%d]", i)
		if !strings.Contains(out, marker) {
			t.Errorf("line %d missing", i)
		}
	}
	if c := strings.Count(out, big); c != 5 {
		t.Errorf("big body occurrences = %d, want 5 (torn or lost)", c)
	}
}

func TestLoggerOutputAvoidsStagingBaseAndCallFields(t *testing.T) {
	l, buf := newTestLogger(t, OptFilterKeys("secret"))
	var states []*lineState
	cl := l.(*coreLogger)
	cl.pool.New = func() any {
		state := &lineState{
			buf:   make([]byte, 0, lineBufInitCap),
			order: make([]Field, 0, lineOrderInitCap),
		}
		states = append(states, state)
		return state
	}

	fields := make([]Field, 140)
	for i := range fields {
		fields[i] = Int("k", i)
	}
	ctx := WithContext(context.Background())
	AddMeta(ctx, Str("trace", "t1"))
	svc := l.With(fields...)
	svc.Info(ctx, "many fields", fields...)

	// 调用返回后复用切片。带 Defer 和 Any 的调用点字段也应直接编码。
	buf.Reset()
	fields[0] = Defer("lazy", func() Field {
		return Int("ignored", 1)
	})
	fields[1] = Any("payload", map[string]int{"n": 2})
	fields[2] = Str("secret", "private")
	svc.Info(ctx, "reused", fields...)
	if !strings.Contains(buf.String(), `trace=[t1] lazy=[1] payload=[{"n":2}] secret=[***]`) {
		t.Fatalf("复用切片后的字段顺序、求值或脱敏错误: %s", buf)
	}
	if fields[0].Type() != deferType || fields[2].str != "private" {
		t.Fatal("求值或脱敏改写了调用方的字段")
	}
	if len(states) == 0 {
		t.Fatal("未观察到分配的 lineState")
	}
	for _, state := range states {
		if cap(state.order) > lineOrderInitCap {
			t.Errorf("预埋和调用点字段不应进入 ls.order，cap(order)=%d", cap(state.order))
		}
	}
}

func TestLoggerBaseDeferPreservesContextSnapshot(t *testing.T) {
	l, buf := newTestLogger(t, OptFilterKeys("secret"))
	ctx := WithContext(context.Background())
	AddMeta(ctx, Str("trace", "t1"))
	svc := l.With(
		Str("secret", "base-secret"),
		Defer("base_defer", func() Field {
			AddField(ctx, Str("added_during_base", "late"))
			return Str("ignored", "base-ok")
		}),
	)

	callFields := make([]Field, 0, 140)
	for i := range 138 {
		callFields = append(callFields, Int(fmt.Sprintf("k%03d", i), i))
	}
	callFields = append(
		callFields,
		Str("secret", "call-secret"),
		Defer("call_defer", func() Field {
			return Str("ignored", "call-ok")
		}),
	)

	svc.Info(ctx, "many fields", callFields...)
	line := buf.String()
	remaining := line
	for _, want := range []string{
		"secret=[***]",
		"base_defer=[base-ok]",
		"trace=[t1]",
		"k000=[0]",
		"k137=[137]",
		"secret=[***]",
		"call_defer=[call-ok]",
	} {
		at := strings.Index(remaining, want)
		if at < 0 {
			t.Fatalf("缺少预期字段或顺序错误 %q: %q", want, line)
		}
		remaining = remaining[at+len(want):]
	}
	if got := strings.Count(line, "secret=[***]"); got != 2 {
		t.Fatalf("脱敏字段次数 = %d，期望 2: %q", got, line)
	}
	if strings.Contains(line, "base-secret") || strings.Contains(line, "call-secret") {
		t.Fatalf("脱敏字段泄露: %q", line)
	}
	if strings.Contains(line, "added_during_base") {
		t.Fatalf("编码前应已固定 ctx 快照，不应输出 Defer 期间新增字段: %q", line)
	}
}

func TestLoggerOutputNoFilterKeysMixedDefer(t *testing.T) {
	l, buf := newTestLogger(t)
	ctx := WithContext(context.Background())
	AddMeta(ctx, Str("trace", "t1"))
	AddField(ctx, Defer("ctx_defer", func() Field {
		return Str("ignored", "ctx-ok")
	}))
	svc := l.With(
		Str("mod", "order"),
		Defer("base_defer", func() Field {
			return Str("ignored", "base-ok")
		}),
	)

	callFields := []Field{
		Int("n", 1),
		Defer("call_defer", func() Field {
			return Str("ignored", "call-ok")
		}),
	}
	svc.Info(ctx, "no filter", callFields...)
	line := buf.String()
	wantSeq := "mod=[order] base_defer=[base-ok] trace=[t1] ctx_defer=[ctx-ok] n=[1] call_defer=[call-ok]"
	if !strings.Contains(line, wantSeq) {
		t.Fatalf("无 filterKeys 路径字段顺序或求值错误: %q", line)
	}
	if callFields[1].Type() != deferType {
		t.Fatal("无 filterKeys 路径不应改写调用方字段")
	}
}

func TestLoggerPoolDropsOversizedState(t *testing.T) {
	t.Run("oversized buf", func(t *testing.T) {
		l, _ := newTestLogger(t)
		cl := l.(*coreLogger)
		cl.pool = &sync.Pool{}

		payload := strings.Repeat("x", lineBufMaxPoolCap+1)
		cl.Info(context.Background(), "huge", Str("body", payload))
		if got := cl.pool.Get(); got != nil {
			t.Fatalf("超过上限的 buf 不应归还到 pool，cap(buf)=%d", cap(got.(*lineState).buf))
		}
	})

	t.Run("oversized ctx order", func(t *testing.T) {
		l, _ := newTestLogger(t)
		cl := l.(*coreLogger)
		cl.pool = &sync.Pool{}

		ctx := WithContext(context.Background())
		for i := range lineOrderMaxPoolCap + 1 {
			AddField(ctx, Int("f", i))
		}
		cl.Info(ctx, "many ctx fields")
		if got := cl.pool.Get(); got != nil {
			t.Fatalf("超过上限的 order 不应归还到 pool，cap(order)=%d", cap(got.(*lineState).order))
		}
	})

	t.Run("panic with oversized buf drops state and clears order", func(t *testing.T) {
		l, _ := newTestLogger(t)
		cl := l.(*coreLogger)
		cl.encoder = failingFieldEncoder{}
		var allocated *lineState
		cl.pool = &sync.Pool{
			New: func() any {
				allocated = &lineState{
					buf:   make([]byte, 0, lineBufInitCap),
					order: make([]Field, 0, lineOrderInitCap),
				}
				return allocated
			},
		}

		ctx := WithContext(context.Background())
		payload := strings.Repeat("x", lineBufMaxPoolCap+1)
		AddMeta(ctx, Str("trace", "t1"))
		// 先让 ctx 段编码返回使 ls.buf 超过池上限，再在调用点编码时触发自定义 Encoder panic。
		AddField(ctx, Str("body", payload))
		func() {
			defer func() {
				if r := recover(); r != "encode failed" {
					t.Fatalf("panic = %v，期望 encode failed", r)
				}
			}()
			cl.Info(ctx, "huge panic", Str("lazy", "boom"))
		}()
		if allocated == nil {
			t.Fatal("未观察到分配的 lineState")
		}
		for i, field := range allocated.order[:cap(allocated.order)] {
			if field.Key != "" || field.str != "" || field.val != nil {
				t.Errorf("panic 丢弃前第 %d 个 ctx 字段仍持有引用", i)
			}
		}
		// 置空 New 后检查池中是否归还了超限对象。
		cl.pool.New = nil
		if got := cl.pool.Get(); got != nil {
			t.Fatalf("panic 且 buf 超限的对象不应归还到 pool，cap(buf)=%d", cap(got.(*lineState).buf))
		}
	})

	t.Run("50KiB log stays within pool cap", func(t *testing.T) {
		l, _ := newTestLogger(t, OptEncoder(DefaultJSONEncoder))
		var states []*lineState
		cl := l.(*coreLogger)
		cl.pool.New = func() any {
			state := &lineState{
				buf:   make([]byte, 0, lineBufInitCap),
				order: make([]Field, 0, lineOrderInitCap),
			}
			states = append(states, state)
			return state
		}

		payload := strings.Repeat("x", 50<<10)
		cl.Info(context.Background(), "50k", Str("body", payload))
		if len(states) == 0 {
			t.Fatal("未观察到分配的 lineState")
		}
		for _, state := range states {
			if cap(state.buf) > lineBufMaxPoolCap {
				t.Errorf("50KiB 日志缓冲 cap=%d 超过了池上限 %d", cap(state.buf), lineBufMaxPoolCap)
			}
		}
	})
}

type durationPrefixEncoder struct {
	TextEncoder
	ctx context.Context
}

func (e durationPrefixEncoder) AppendPrefix(buf []byte, level Level, now time.Time, caller string) []byte {
	time.Sleep(10 * time.Millisecond)
	AddDownstreamDurationAuto(e.ctx, "late", time.Millisecond)
	return e.TextEncoder.AppendPrefix(buf, level, now, caller)
}

func TestInfoDurationSnapshotsBeforeEncoding(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := NewRequestScope(t.Context())
		l, buf := newTestLogger(t, OptEncoder(durationPrefixEncoder{ctx: ctx}))
		old := Default()
		SetDefault(l)
		defer SetDefault(old)

		time.Sleep(time.Millisecond)
		InfoDuration(ctx, "done")
		line := buf.String()
		if strings.Contains(line, "late_1_duration_ms") ||
			!strings.Contains(line, "self_duration_ms=[1.000] total_duration_ms=[1.000]") {
			t.Fatalf("本次汇总包含了前缀编码耗时或编码期间新增的下游记录: %q", line)
		}

		buf.Reset()
		InfoDuration(ctx, "again")
		if !strings.Contains(buf.String(), "late_1_duration_ms=[1.000] self_duration_ms=[10.000] total_duration_ms=[11.000]") {
			t.Fatalf("再次汇总应包含上次编码期间登记的下游记录: %q", buf.String())
		}
	})
}

func TestInfoDurationLineStateReuseAndSafety(t *testing.T) {
	t.Run("snapshot before defer, filter keys, and clear ctx refs", func(t *testing.T) {
		l, buf := newTestLogger(t, OptFilterKeys("self_duration_ms"))
		old := Default()
		SetDefault(l)
		t.Cleanup(func() { SetDefault(old) })

		var allocated *lineState
		cl := l.(*coreLogger)
		cl.pool = &sync.Pool{
			New: func() any {
				allocated = &lineState{
					buf:   make([]byte, 0, lineBufInitCap),
					order: make([]Field, 0, lineOrderInitCap),
				}
				return allocated
			},
		}

		ctx := NewRequestScope(context.Background(), "req-1")
		for i := range 5 {
			AddField(ctx, Str(fmt.Sprintf("ctx_%d", i), "secret-ref"))
		}
		InfoDuration(ctx, "done", Defer("late", func() Field {
			AddDownstreamDurationAuto(ctx, "late_db", time.Millisecond)
			return Str("ignored", "ok")
		}))

		line := buf.String()
		if !strings.Contains(line, "late=[ok] self_duration_ms=[***] total_duration_ms=[") {
			t.Fatalf("耗时汇总输出或脱敏不符合预期: %q", line)
		}
		if strings.Contains(line, "late_db_1_duration_ms") {
			t.Fatalf("编码前应已快照下游耗时，不应包含 Defer 期间新增记录: %q", line)
		}
		if allocated == nil {
			t.Fatal("未观察到分配的 lineState")
		}
		for i, field := range allocated.order[:cap(allocated.order)] {
			if field.Key != "" || field.str != "" || field.val != nil {
				t.Errorf("归还后 ls.order[%d] 仍残留引用: %+v", i, field)
			}
		}
	})

	t.Run("oversized downstream preserves reusable buffers", func(t *testing.T) {
		l, buf := newTestLogger(t)
		old := Default()
		SetDefault(l)
		t.Cleanup(func() { SetDefault(old) })

		// 直接检查本次使用的行缓冲，避免依赖 sync.Pool 一定返回同一个对象。
		order := make([]Field, 0, lineOrderInitCap)
		state := &lineState{
			buf:   make([]byte, 0, 8<<10),
			order: order,
		}
		l.(*coreLogger).pool.New = func() any { return state }

		ctx := NewRequestScope(context.Background(), "req-many")
		for range lineOrderMaxPoolCap {
			AddDownstreamDurationAuto(ctx, "db", time.Millisecond)
		}
		InfoDuration(ctx, "many downstreams")
		if got := strings.Count(buf.String(), "_duration_ms="); got != lineOrderMaxPoolCap+2 {
			t.Fatalf("超限时耗时字段数 = %d，期望 %d", got, lineOrderMaxPoolCap+2)
		}
		if cap(state.order) != cap(order) || &state.order[:1][0] != &order[:1][0] {
			t.Fatalf("超限耗时切片替换了原字段缓冲，cap(order)=%d", cap(state.order))
		}
		if order[:1][0].Key != "" {
			t.Fatal("原字段缓冲仍保留请求字段")
		}
	})
}
