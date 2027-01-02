package pprofx

import (
	"bytes"
	"compress/gzip"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"runtime"
	"runtime/pprof"
	"runtime/trace"
	"strings"
	"testing"
	"time"
)

func get(h http.Handler, path string) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/debug/pprof/"+path, nil))
	return w
}

func TestEndpoints(t *testing.T) {
	for _, tc := range []struct {
		h        http.Handler
		enabled  []string
		disabled []string
	}{
		{
			h:        New(),
			enabled:  []string{"profile", "heap", "allocs", "goroutine", "trace"},
			disabled: []string{"mutex", "block"},
		},
		{
			h: NewWithConfig(Config{
				DisableCPU:       true,
				DisableHeap:      true,
				DisableAllocs:    true,
				DisableGoroutine: true,
				DisableTrace:     true,
				EnableMutex:      true,
				EnableBlock:      true,
			}),
			enabled:  []string{"mutex", "block"},
			disabled: []string{"profile", "heap", "allocs", "goroutine", "trace"},
		},
	} {
		index := get(tc.h, "")
		if trace.IsEnabled() {
			t.Fatal("构造 Handler 或访问目录不应启动跟踪")
		}
		if index.Code != 200 || index.Header().Get("Cache-Control") != "no-store" ||
			index.Result().Header.Get("X-Go-Pprof") != "" {
			t.Fatalf("目录响应 = %v", index.Result())
		}
		for _, name := range tc.enabled {
			if !strings.Contains(index.Body.String(), "/debug/pprof/"+name) {
				t.Fatalf("目录缺少 %s: %s", name, index.Body)
			}
			if name != "profile" && name != "trace" {
				checkProfile(t, get(tc.h, name))
			}
		}
		for _, name := range append(tc.disabled, "cmdline", "symbol", "threadcreate", "unknown", "heap/x", "../heap") {
			w := get(tc.h, name)
			if strings.Contains(index.Body.String(), "/debug/pprof/"+name) || w.Code != 404 ||
				w.Result().Header.Get("X-Go-Pprof") != "" {
				t.Fatalf("意外暴露 %s", name)
			}
		}
	}
	if _, route := http.DefaultServeMux.Handler(httptest.NewRequest("GET", "/debug/pprof/profile", nil)); route != "" {
		t.Fatalf("默认路由意外注册 %q", route)
	}
}

func checkProfile(t *testing.T, w *httptest.ResponseRecorder) {
	t.Helper()
	if w.Code != 200 || w.Header().Get("Content-Type") != "application/octet-stream" ||
		w.Result().Header.Get("X-Go-Pprof") != "" {
		t.Fatalf("采集响应 = %d %v", w.Code, w.Header())
	}
	z, err := gzip.NewReader(w.Body)
	if err != nil {
		t.Fatal(err)
	}
	defer z.Close()
	if n, err := io.Copy(io.Discard, z); err != nil || n == 0 {
		t.Fatalf("无效的 pprof 输出，长度 %d，错误 %v", n, err)
	}
}

func checkPprofError(t *testing.T, target string, w *httptest.ResponseRecorder, status int, message string) {
	t.Helper()
	header := w.Result().Header
	if marker := header.Get("X-Go-Pprof"); marker != "1" {
		t.Errorf("%s 返回 HTTP %d，X-Go-Pprof = %q，期望 1", target, w.Code, marker)
	}
	if w.Code != status || !strings.HasPrefix(header.Get("Content-Type"), "text/plain") ||
		w.Body.String() != message+"\n" {
		t.Errorf("%s 期望 HTTP %d 和纯文本 %q，得到 %d %v %q", target, status, message, w.Code, header, w.Body)
	}
}

func TestParameters(t *testing.T) {
	h := NewWithConfig(Config{EnableBlock: true})
	for _, method := range []string{"POST", "HEAD", "PUT"} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(method, "/debug/pprof/heap", nil))
		checkPprofError(t, method, w, http.StatusMethodNotAllowed, "GET required")
		if w.Header().Get("Allow") != "GET" {
			t.Fatalf("%s 响应 = %v", method, w.Result())
		}
	}
	for _, path := range []string{
		"profile?seconds=31", "trace?seconds=6", "profile?seconds=0", "trace?seconds=-1",
		"profile?seconds=", "profile?seconds=1&seconds=2", "trace?seconds=1.5", "trace?debug=1",
		"profile?seconds=18446744073709551616", "profile?seconds=%xx", "heap?gc=1", "allocs?seconds=2",
		"heap?debug=2", "block?debug=x", "goroutine?debug=3", "goroutine?debug=1&debug=2",
	} {
		checkPprofError(t, path, get(h, path), http.StatusBadRequest, "invalid profiling parameters")
	}
	checkProfile(t, get(h, "heap?debug=0"))
	for _, path := range []string{"heap?debug=1", "goroutine?debug=2"} {
		w := get(h, path)
		if w.Code != 200 || !strings.HasPrefix(w.Header().Get("Content-Type"), "text/plain") ||
			w.Result().Header.Get("X-Go-Pprof") != "" {
			t.Fatalf("%s 响应 = %v", path, w.Result())
		}
		if strings.HasPrefix(path, "goroutine") && !strings.Contains(w.Body.String(), "TestParameters") {
			t.Fatal("缺少当前协程调用栈")
		}
	}
}

type failedSnapshotWriter struct {
	*httptest.ResponseRecorder
}

func (w failedSnapshotWriter) Write(p []byte) (int, error) {
	// 模拟响应刚写出一个字节，客户端就断开连接。
	n, _ := w.ResponseRecorder.Write(p[:min(1, len(p))])
	return n, io.ErrClosedPipe
}

func TestSnapshotWriteFailure(t *testing.T) {
	h := New()
	w := failedSnapshotWriter{httptest.NewRecorder()}
	defer func() {
		if v := recover(); v != http.ErrAbortHandler {
			t.Fatalf("快照写出失败应中断响应，得到 %v", v)
		}
		if w.Body.Len() != 1 {
			t.Errorf("写出失败后仍追加了数据，响应长度 %d", w.Body.Len())
		}
		checkProfile(t, get(h, "heap"))
	}()
	h.ServeHTTP(w, httptest.NewRequest("GET", prefix+"heap", nil))
}

type deadlineRecorder struct {
	*httptest.ResponseRecorder
	deadline time.Time
	err      error
}

func (w *deadlineRecorder) SetWriteDeadline(deadline time.Time) error {
	w.deadline = deadline
	return w.err
}

func TestCanceledBeforeCapture(t *testing.T) {
	h := NewWithConfig(Config{
		EnableMutex: true,
		EnableBlock: true,
	})
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	for _, path := range []string{"profile", "trace", "heap", "allocs", "goroutine?debug=2", "mutex", "block"} {
		w := &deadlineRecorder{ResponseRecorder: httptest.NewRecorder()}
		h.ServeHTTP(w, httptest.NewRequestWithContext(ctx, "GET", prefix+path, nil))
		if w.Code != http.StatusServiceUnavailable {
			t.Errorf("%s 采集前取消返回 HTTP %d，期望 503", path, w.Code)
		}
		if w.Body.Len() != 0 || !w.deadline.IsZero() || w.Result().Header.Get("X-Go-Pprof") != "" {
			t.Errorf("%s 采集前取消后响应头 %v，正文 %d 字节，写入期限 %v", path, w.Header(), w.Body.Len(), w.deadline)
		}
	}
	checkProfile(t, get(h, "heap"))
}

func TestCaptureWriteDeadline(t *testing.T) {
	h := New()
	// 模拟设置期限失败，验证采集开始前的写入预算，无需实际等待完整采集周期。
	for _, tc := range []struct {
		path    string
		timeout time.Duration
	}{
		{"profile?seconds=1", 4 * time.Second},
		{"profile", 33 * time.Second},
		{"profile?seconds=30", 33 * time.Second},
		{"trace", 2 * time.Second},
		{"trace?seconds=5", 6 * time.Second},
	} {
		w := &deadlineRecorder{ResponseRecorder: httptest.NewRecorder(), err: io.ErrClosedPipe}
		start := time.Now()
		h.ServeHTTP(w, httptest.NewRequest("GET", prefix+tc.path, nil))
		name, _, _ := strings.Cut(tc.path, "?")
		checkPprofError(t, tc.path, w.ResponseRecorder, http.StatusInternalServerError, "cannot set "+name+" write deadline")
		if trace.IsEnabled() {
			t.Fatalf("%s 设置写入期限失败后仍启动了跟踪", tc.path)
		}
		if w.deadline.Before(start.Add(tc.timeout)) || w.deadline.After(time.Now().Add(tc.timeout)) {
			t.Fatalf("%s 写入期限 %v，期望预留 %v", tc.path, w.deadline, tc.timeout)
		}
	}

	server := &http.Server{WriteTimeout: 1500 * time.Millisecond}
	parent := context.WithValue(t.Context(), http.ServerContextKey, server)
	for _, path := range []string{"profile?seconds=1", "trace"} {
		// 请求的截止时间比服务写入超时和采集的写入预算都早。
		deadline := time.Now().Add(time.Second)
		short, cancel := context.WithDeadline(parent, deadline)
		w := &deadlineRecorder{ResponseRecorder: httptest.NewRecorder(), err: io.ErrClosedPipe}
		h.ServeHTTP(w, httptest.NewRequestWithContext(short, "GET", prefix+path, nil))
		cancel()
		if !w.deadline.Equal(deadline) {
			t.Fatalf("%s 未保留更早的请求期限，得到 %v，期望 %v", path, w.deadline, deadline)
		}

		// 没有请求截止时间时，不应延长宿主的短写入超时。
		w = &deadlineRecorder{ResponseRecorder: httptest.NewRecorder()}
		h.ServeHTTP(w, httptest.NewRequestWithContext(parent, "GET", prefix+path, nil))
		if !w.deadline.IsZero() || w.Code != http.StatusOK || w.Body.Len() == 0 {
			t.Fatalf("%s 写入期限 %v，响应 %d，长度 %d", path, w.deadline, w.Code, w.Body.Len())
		}
	}

	w := &deadlineRecorder{ResponseRecorder: httptest.NewRecorder()}
	h.ServeHTTP(w, httptest.NewRequest("GET", prefix+"goroutine", nil))
	if !w.deadline.IsZero() {
		t.Fatalf("普通快照不应设置采集写入期限 %v", w.deadline)
	}
	checkProfile(t, w.ResponseRecorder)
}

func TestTimedProfiles(t *testing.T) {
	h := New()
	checkProfile(t, get(h, "profile?seconds=1"))
	w := get(h, "trace")
	if w.Code != 200 || !bytes.HasPrefix(w.Body.Bytes(), []byte("go 1.")) ||
		w.Result().Header.Get("X-Go-Pprof") != "" || trace.IsEnabled() {
		t.Fatalf("执行跟踪响应 = %v，长度 %d", w.Result(), w.Body.Len())
	}
}

func TestCaptureBusyAndCancel(t *testing.T) {
	h := New()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	w := &deadlineRecorder{ResponseRecorder: httptest.NewRecorder()}
	start := time.Now()
	done := make(chan struct{})
	go func() {
		defer close(done)
		h.ServeHTTP(w, httptest.NewRequestWithContext(ctx, "GET", "/debug/pprof/trace?seconds=5", nil))
	}()
	deadline := time.Now().Add(2 * time.Second)
	for !trace.IsEnabled() {
		if time.Now().After(deadline) {
			t.Fatal("跟踪未启动")
		}
		time.Sleep(time.Millisecond)
	}
	checkPprofError(t, "heap", get(New(), "heap"), http.StatusTooManyRequests, "profiling in progress")
	if get(h, "").Code != 200 {
		t.Error("采集期间目录仍应可用")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("取消后跟踪未结束")
	}
	if w.deadline.Before(start.Add(6*time.Second)) || w.deadline.After(time.Now().Add(6*time.Second)) {
		t.Fatalf("5 秒跟踪的写入期限 = %v", w.deadline)
	}
	if trace.IsEnabled() {
		t.Fatal("跟踪未停止")
	}
	checkProfile(t, get(h, "goroutine"))
}

type cancelOnWaitContext struct {
	context.Context
	cancel context.CancelFunc
}

func (ctx cancelOnWaitContext) Done() <-chan struct{} {
	// timed 在启动采集后读取 Done，此时取消无需猜测采集启动耗时。
	ctx.cancel()
	return ctx.Context.Done()
}

func TestCPUProfileCancel(t *testing.T) {
	h := New()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	req := httptest.NewRequestWithContext(cancelOnWaitContext{
		Context: ctx,
		cancel:  cancel,
	}, "GET", prefix+"profile", nil)
	w := httptest.NewRecorder()
	start := time.Now()
	h.ServeHTTP(w, req)
	if elapsed := time.Since(start); ctx.Err() != context.Canceled || elapsed > 5*time.Second {
		t.Fatalf("CPU 采集未在取消后提前结束，耗时 %v，错误 %v", elapsed, ctx.Err())
	}
	checkProfile(t, w)
	if err := pprof.StartCPUProfile(io.Discard); err != nil {
		t.Fatalf("取消后无法重新启动 CPU 采集：%v", err)
	}
	pprof.StopCPUProfile()
	checkProfile(t, get(h, "heap"))
}

func TestExternalCPUProfile(t *testing.T) {
	if err := pprof.StartCPUProfile(io.Discard); err != nil {
		t.Fatal(err)
	}
	defer pprof.StopCPUProfile()
	checkPprofError(t, "profile", get(New(), "profile"), http.StatusTooManyRequests, "profiling in progress")
	if pprof.StartCPUProfile(io.Discard) == nil {
		t.Fatal("误停了外部采集")
	}
}

func TestExternalTrace(t *testing.T) {
	h := New()
	if err := trace.Start(io.Discard); err != nil {
		t.Fatal(err)
	}
	w := get(h, "trace")
	enabled := trace.IsEnabled()
	trace.Stop()
	checkPprofError(t, "trace", w, http.StatusTooManyRequests, "profiling in progress")
	if !enabled {
		t.Fatal("误停了外部跟踪")
	}
	checkProfile(t, get(h, "heap"))
}

func TestSampling(t *testing.T) {
	previous := runtime.SetMutexProfileFraction(37)
	defer runtime.SetMutexProfileFraction(previous)
	cfg := Config{
		EnableMutex: true,
		EnableBlock: true,
	}
	_ = NewWithConfig(cfg)
	stop := Config{}.StartSampling()
	stop()
	if got := runtime.SetMutexProfileFraction(-1); got != 37 {
		t.Fatalf("构造或默认配置修改了已有采样，得到 %d", got)
	}
	stop = cfg.StartSampling()
	defer stop()
	if got := runtime.SetMutexProfileFraction(-1); got != 10 {
		t.Fatalf("Mutex 采样分母 = %d", got)
	}
	// 制造一个长于采样周期的阻塞，确认已真正启用运行时采样。
	<-time.After(10 * time.Millisecond)
	if w := get(NewWithConfig(cfg), "block?debug=1"); !strings.Contains(w.Body.String(), "TestSampling") {
		t.Fatalf("未取得阻塞样本: %s", w.Body)
	}
	stop()
	if got := runtime.SetMutexProfileFraction(-1); got != 37 {
		t.Fatalf("未恢复 Mutex 采样，得到 %d", got)
	}
}
