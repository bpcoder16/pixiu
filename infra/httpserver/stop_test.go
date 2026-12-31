package httpserver

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/bpcoder16/pixiu/logit"
)

// stopAndWait 仅用于测试清理；生产调用方显式传递统一的排空期限。
func stopAndWait(stop func() error, wait func(context.Context) error, cancel func()) error {
	err := stop()
	ctx, done := context.WithTimeout(context.Background(), 5*time.Second)
	defer done()
	waitErr := wait(ctx)
	if waitErr != nil {
		cancel()
	}
	return errors.Join(err, waitErr)
}

func TestStopRejectsNewRequests(t *testing.T) {
	s, err := New(Config{}, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		t.Error("停收后仍执行了业务 Handler")
	}))
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Stop(); err != nil {
		t.Fatal(err)
	}

	// 直接进入请求包装层，避免监听器先关闭而无法验证拒绝分支。
	w := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	s.http.Handler.ServeHTTP(w, req)
	if w.Code != http.StatusServiceUnavailable {
		t.Errorf("停收后响应状态 = %d，期望 503", w.Code)
	}
	if got := w.Body.String(); got != "server stopping\n" {
		t.Errorf("停收后响应正文 = %q，期望 %q", got, "server stopping\n")
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := s.Wait(ctx); err != nil {
		t.Fatal("停收后排空失败", err)
	}
}

func TestCancelAbortsResponse(t *testing.T) {
	entered := make(chan struct{})
	s, err := New(Config{}, http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		close(entered)
		select {
		case <-r.Context().Done():
		case <-time.After(time.Second):
			t.Error("Handler 未收到取消通知")
		}
	}))
	if err != nil {
		t.Fatal(err)
	}

	// 直接调用包装层会绕过 BaseContext，显式关联服务端的取消信号。
	req := httptest.NewRequestWithContext(s.ctx, http.MethodGet, "/", nil)
	recovered := make(chan any, 1)
	go func() {
		defer func() { recovered <- recover() }()
		s.http.Handler.ServeHTTP(httptest.NewRecorder(), req)
	}()
	awaitResult(t, entered)
	s.Cancel()
	if got := awaitResult(t, recovered); got != http.ErrAbortHandler {
		t.Errorf("取消后捕获的 panic = %v，期望 http.ErrAbortHandler", got)
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := s.Wait(ctx); err != nil {
		t.Fatal("中止响应后排空失败", err)
	}
}

func TestCancelBeforeRun(t *testing.T) {
	s, err := New(Config{Addr: "127.0.0.1:0"}, http.NotFoundHandler())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = stopAndWait(s.Stop, s.Wait, s.Cancel) })
	s.Cancel()
	s.Cancel()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := s.Wait(ctx); err != nil {
		t.Errorf("未启动实例 Cancel 后未完成关闭: %v", err)
	}
	if err := s.Run(); !errors.Is(err, ErrClosed) {
		t.Errorf("Cancel 后 Run = %v, 期望 ErrClosed", err)
	}
	if err := stopAndWait(s.Stop, s.Wait, s.Cancel); err != nil {
		t.Fatal("Cancel 后重复停收", err)
	}
}

// 模拟监听器已关闭，但 Accept 尚未返回，标准库 Close 和 Shutdown 都会等待它。
type delayedAcceptListener struct {
	net.Listener
	entered chan struct{}
	release chan struct{}
}

func (ln *delayedAcceptListener) Accept() (net.Conn, error) {
	close(ln.entered)
	conn, err := ln.Listener.Accept()
	<-ln.release
	return conn, err
}

func TestCancelDoesNotWaitForListener(t *testing.T) {
	s, err := New(Config{}, http.NotFoundHandler())
	if err != nil {
		t.Fatal(err)
	}
	base, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ln := &delayedAcceptListener{
		Listener: base,
		entered:  make(chan struct{}),
		release:  make(chan struct{}),
	}
	release := sync.OnceFunc(func() { close(ln.release) })
	defer release()
	served := make(chan error, 1)
	go func() { served <- s.serve(ln) }()
	awaitResult(t, ln.entered)
	returned := make(chan struct{})
	go func() {
		s.Cancel()
		s.Cancel()
		close(returned)
	}()
	select {
	case <-returned:
	case <-time.After(time.Second):
		t.Fatal("Cancel 等待了监听器退出")
	}
	if s.ctx.Err() != context.Canceled {
		t.Fatal("Cancel 返回前未通知请求取消")
	}
	select {
	case <-s.done:
		t.Fatal("监听器尚未退出就报告排空")
	default:
	}
	release()
	if err := awaitResult(t, served); err != nil {
		t.Fatal(err)
	}
	if err := stopAndWait(s.Stop, s.Wait, s.Cancel); err != nil {
		t.Fatal(err)
	}
}

type startupWriteFunc func([]byte) (int, error)

func (f startupWriteFunc) Write(p []byte) (int, error) { return f(p) }

func TestWaitIncludesStartup(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	if err := ln.Close(); err != nil {
		t.Fatal(err)
	}
	entered, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	logger := logit.MustNew(logit.OptWriter(logit.NewWriter(startupWriteFunc(func(p []byte) (int, error) {
		// 在监听成功、listener 尚未交给 Serve 时暂停启动。
		close(entered)
		<-release
		return len(p), nil
	}))))
	previous := logit.Default()
	logit.SetDefault(logger)
	t.Cleanup(func() {
		logit.SetDefault(previous)
		_ = logit.Close(logger)
	})
	s, err := New(Config{Addr: addr}, http.NotFoundHandler())
	if err != nil {
		t.Fatal(err)
	}
	served := make(chan error, 1)
	go func() { served <- s.Run() }()
	t.Cleanup(func() {
		unblock()
		_ = stopAndWait(s.Stop, s.Wait, s.Cancel)
	})
	awaitResult(t, entered)
	if err := s.Stop(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	if err := s.Wait(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("启动未收尾时 Wait = %v, 期望超时", err)
	}
	unblock()
	if err := stopAndWait(s.Stop, s.Wait, s.Cancel); err != nil {
		t.Fatal(err)
	}
	// Wait 成功后 listener 必须已经释放，允许其他实例接管地址。
	ln, err = net.Listen("tcp", addr)
	if err != nil {
		t.Fatal("Wait 完成后端口未释放", err)
	}
	_ = ln.Close()
	if err := awaitResult(t, served); err != nil {
		t.Fatal(err)
	}
}
