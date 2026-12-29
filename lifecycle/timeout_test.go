package lifecycle

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func TestCloseSharesDeadlineAndFreezesResult(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const timeout = 60 * time.Millisecond
		const firstDuration = 20 * time.Millisecond
		stack, err := New(timeout)
		if err != nil {
			t.Fatal(err)
		}
		var skipped bool
		var secondStarted time.Time
		release := make(chan struct{})
		finish := sync.OnceFunc(func() { close(release) })
		defer finish()
		want := errors.New("已完成的关闭失败")
		late := errors.New("迟到错误")
		if err := stack.Register(func() error {
			skipped = true
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := stack.Register(func() error {
			secondStarted = time.Now()
			<-release
			return late
		}); err != nil {
			t.Fatal(err)
		}
		if err := stack.Register(func() error {
			time.Sleep(firstDuration)
			return want
		}); err != nil {
			t.Fatal(err)
		}

		started := time.Now()
		err = stack.Close()
		synctest.Wait()
		if elapsed := time.Since(started); elapsed != timeout {
			t.Fatalf("总回收耗时 %s，期望 %s", elapsed, timeout)
		}
		if waited := time.Since(secondStarted); waited != timeout-firstDuration {
			t.Fatalf("第二个回调等待了 %s，期望 %s", waited, timeout-firstDuration)
		}
		if !errors.Is(err, ErrCloseTimeout) || !errors.Is(err, context.DeadlineExceeded) || !errors.Is(err, want) {
			t.Fatalf("关闭结果丢失期限或已完成错误: %v", err)
		}
		if skipped || stack.Close() != err {
			t.Fatal("超时后继续关闭或重复调用改变了结果")
		}
		finish()
		synctest.Wait()
		if stack.Close() != err || errors.Is(err, late) {
			t.Fatal("迟到回调改变了已发布的超时结果")
		}
	})
}

func TestNewCloseTimeout(t *testing.T) {
	if _, err := New(-time.Second); err == nil {
		t.Fatal("接受负期限")
	}
	s, err := New(0)
	if err != nil || s.closeTimeout != 30*time.Second {
		t.Fatalf("默认期限应为 30 秒: %+v, %v", s, err)
	}
}

func TestEmptyStackCloseWithShortTimeout(t *testing.T) {
	stack, err := New(time.Nanosecond)
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := stack.Close(); err != nil {
			t.Fatalf("空栈关闭应返回 nil，得到 %v", err)
		}
	}
	if err := stack.Register(func() error { return nil }); !errors.Is(err, ErrClosed) {
		t.Fatalf("空栈关闭后登记应返回 ErrClosed，得到 %v", err)
	}
}

func TestZeroStackCloseTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var stack Stack
		release := make(chan struct{})
		defer close(release)
		if err := stack.Register(func() error {
			<-release
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		start := time.Now()
		err := stack.Close()
		if elapsed := time.Since(start); !errors.Is(err, ErrCloseTimeout) || elapsed != 30*time.Second {
			t.Fatalf("零值栈 Close 耗时 %s，错误为 %v", elapsed, err)
		}
	})
}

type blockingPanicValue struct {
	formatted chan struct{}
	release   <-chan struct{}
}

func (p *blockingPanicValue) String() string {
	select {
	case p.formatted <- struct{}{}:
	default:
	}
	<-p.release
	return "阻塞的 panic 文本"
}

func TestCloseTimeoutDoesNotFormatPanicValue(t *testing.T) {
	stack, err := New(500 * time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	release := make(chan struct{})
	finish := sync.OnceFunc(func() { close(release) })
	defer finish()
	value := &blockingPanicValue{
		formatted: make(chan struct{}, 1),
		release:   release,
	}
	started, panicked := make(chan struct{}), make(chan struct{})
	_ = stack.Register(func() error {
		close(started)
		<-release // 故意阻塞后续回收，验证 panic 不妨碍总期限生效。
		return nil
	})
	_ = stack.Register(func() error {
		close(panicked)
		panic(value)
	})
	firstDone := make(chan struct{})
	var recovered any
	go func() {
		defer close(firstDone)
		defer func() { recovered = recover() }()
		_ = stack.Close()
	}()
	defer func() {
		finish()
		select {
		case <-firstDone:
		case <-time.After(3 * time.Second):
			t.Error("解除阻塞后首次 Close 未结束")
		}
	}()
	select {
	case <-panicked:
	case <-time.After(3 * time.Second):
		t.Fatal("发生 panic 的回调未启动")
	}
	waiterDone := make(chan error, 1)
	go func() { waiterDone <- stack.Close() }()
	select {
	case <-firstDone:
	case <-value.formatted:
		t.Fatal("Close 同步格式化 panic 值，可能阻塞总回收期限")
	case <-time.After(3 * time.Second):
		t.Fatal("Close 未在总回收期限后返回")
	}
	if recovered != value {
		t.Fatal("首次 Close 未传播原始 panic 值")
	}
	select {
	case <-started:
	default:
		t.Fatal("panic 后未继续回收其余资源")
	}
	select {
	case err = <-waiterDone:
	case <-time.After(3 * time.Second):
		t.Fatal("并发 Close 未解除等待")
	}
	if !errors.Is(err, ErrCloseTimeout) || !errors.Is(err, context.DeadlineExceeded) || stack.Close() != err {
		t.Fatal("后续 Close 未保留相同的超时结果")
	}
	finish()
	if !strings.Contains(err.Error(), "lifecycle: close panic: 阻塞的 panic 文本") {
		t.Fatalf("汇总错误丢失 panic 信息: %v", err)
	}
}

func TestLastCloserCompletedAtDeadlineDoesNotReportTimeout(t *testing.T) {
	want := errors.New("最后一个关闭函数失败")
	synctest.Test(t, func(t *testing.T) {
		stack, err := New(50 * time.Millisecond)
		if err != nil {
			t.Fatal(err)
		}
		if err := stack.Register(func() error {
			time.Sleep(50*time.Millisecond - time.Nanosecond)
			return want
		}); err != nil {
			t.Fatal(err)
		}
		err = stack.Close()
		if !errors.Is(err, want) || errors.Is(err, ErrCloseTimeout) || errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("期限前完成的最后关闭函数返回异常错误: %v", err)
		}
	})
	for range 64 {
		synctest.Test(t, func(t *testing.T) {
			stack, err := New(50 * time.Millisecond)
			if err != nil {
				t.Fatal(err)
			}
			if err := stack.Register(func() error {
				time.Sleep(50 * time.Millisecond)
				return want
			}); err != nil {
				t.Fatal(err)
			}
			err = stack.Close()
			if errors.Is(err, want) {
				if errors.Is(err, ErrCloseTimeout) || errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("全部关闭函数已完成却误报超时: %v", err)
				}
				return
			}
			if !errors.Is(err, ErrCloseTimeout) || !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("未收集最后结果时应返回超时错误: %v", err)
			}
		})
	}
}

func TestExpiredDeadlineStopsBeforeNextCloser(t *testing.T) {
	firstErr := errors.New("首个关闭函数失败")
	for range 64 {
		synctest.Test(t, func(t *testing.T) {
			stack, err := New(50 * time.Millisecond)
			if err != nil {
				t.Fatal(err)
			}
			var nextStarted atomic.Bool
			if err := stack.Register(func() error {
				nextStarted.Store(true)
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if err := stack.Register(func() error {
				time.Sleep(50 * time.Millisecond)
				return firstErr
			}); err != nil {
				t.Fatal(err)
			}
			err = stack.Close()
			if nextStarted.Load() {
				t.Fatalf("截止时刻后仍启动了下一个关闭函数，err=%v", err)
			}
			if !errors.Is(err, ErrCloseTimeout) || !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("截止时刻未返回超时错误: %v", err)
			}
		})
	}
}
