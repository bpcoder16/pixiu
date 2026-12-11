package conc

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
)

func TestForEachInputs(t *testing.T) {
	ctx := t.Context()
	fn := func(context.Context, *int) error {
		t.Error("不应调用回调")
		return nil
	}
	if err := ForEach(nil, []int{1}, 1, fn); err != ErrInvalidContext {
		t.Fatal(err)
	}
	if err := ForEach(ctx, []int{1}, 0, fn); err != ErrInvalidLimit {
		t.Fatal(err)
	}
	if err := ForEach(ctx, []int{1}, 1, nil); err != ErrNilTask {
		t.Fatal(err)
	}
	if err := ForEach(ctx, nil, 1, fn); err != nil {
		t.Fatal(err)
	}
	parent, cancel := context.WithCancelCause(ctx)
	cause := errors.New("调用方终止")
	cancel(cause)
	for _, items := range [][]int{{1}, {1, 2}} {
		if err := ForEach(parent, items, 2, fn); err != cause {
			t.Fatal(err)
		}
	}
}

func TestForEachSerialWriteback(t *testing.T) {
	for _, tc := range []struct {
		items []int
		limit int
	}{
		{[]int{1}, 4},
		{[]int{1, 2, 3}, 1},
	} {
		next := 0
		err := ForEach(t.Context(), tc.items, tc.limit, func(_ context.Context, item *int) error {
			if next >= len(tc.items) || item != &tc.items[next] {
				return errors.New("回调未按顺序收到原切片元素")
			}
			*item *= 2
			next++
			return nil
		})
		if err != nil || next != len(tc.items) {
			t.Fatalf("执行 %d 次，错误 %v", next, err)
		}
		for i, value := range tc.items {
			if value != 2*(i+1) {
				t.Fatalf("第 %d 项写回结果为 %d", i, value)
			}
		}
	}
}

func TestForEachLimitAndWriteback(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		items := make([]int, 17)
		release := make(chan struct{})
		var started atomic.Int32
		done := make(chan error, 1)
		go func() {
			done <- ForEach(t.Context(), items, 3, func(_ context.Context, item *int) error {
				started.Add(1)
				<-release
				*item++
				return nil
			})
		}()
		synctest.Wait()
		if started.Load() != 3 {
			t.Errorf("阻塞期间启动了 %d 项", started.Load())
		}
		close(release)
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		for i, n := range items {
			if n != 1 {
				t.Errorf("第 %d 项被处理 %d 次", i, n)
			}
		}
	})
}

func TestForEachHighLimit(t *testing.T) {
	const size = 1024
	items := make([]int, size)
	err := ForEach(t.Context(), items, size, func(_ context.Context, item *int) error {
		*item++
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	for i, count := range items {
		if count != 1 {
			t.Fatalf("第 %d 项执行了 %d 次", i, count)
		}
	}

	failure := errors.New("首项失败")
	var active atomic.Int32
	err = ForEach(t.Context(), items, size, func(ctx context.Context, item *int) error {
		if item == &items[0] {
			return failure
		}
		active.Add(1)
		defer active.Add(-1)
		<-ctx.Done()
		return ctx.Err()
	})
	if err != failure || active.Load() != 0 {
		t.Fatalf("首项失败后仍有 %d 个回调在执行，错误 %v", active.Load(), err)
	}
}

func TestForEachCancelsAndWaits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		started, release := make(chan struct{}), make(chan struct{})
		failure := errors.New("失败")
		done := make(chan error, 1)
		go func() {
			done <- ForEach(t.Context(), []int{0, 1, 2}, 2, func(ctx context.Context, item *int) error {
				switch *item {
				case 0:
					close(started)
					<-ctx.Done()
					<-release
					return ctx.Err()
				case 1:
					<-started
					return failure
				default:
					t.Error("取消后仍开始新任务")
					return nil
				}
			})
		}()
		synctest.Wait()
		select {
		case <-done:
			t.Fatal("在途任务退出前已返回")
		default:
		}
		close(release)
		if err := <-done; err != failure || t.Context().Err() != nil {
			t.Fatalf("未保留原始错误或取消了父 context: %v", err)
		}
	})
}

func TestForEachParentCanceledDuringWork(t *testing.T) {
	for _, limit := range []int{1, 2} {
		parent, cancel := context.WithCancelCause(t.Context())
		cause := errors.New("调用方中止遍历")
		var calls atomic.Int32
		err := ForEach(parent, []int{0, 1, 2}, limit, func(ctx context.Context, _ *int) error {
			calls.Add(1)
			cancel(cause)
			return ctx.Err()
		})
		if n := calls.Load(); err != cause || n < 1 || int(n) > limit {
			t.Fatalf("并发上限 %d，执行 %d 次，返回 %v", limit, n, err)
		}
	}
}

func TestForEachPanic(t *testing.T) {
	for _, limit := range []int{1, 2} {
		err := ForEach(t.Context(), []int{0, 1}, limit, func(_ context.Context, item *int) error {
			if *item == 1 {
				panic("失败")
			}
			return nil
		})
		p, ok := errors.AsType[*PanicError](err)
		if !ok || p.TaskName != "1" || p.Value != "失败" || len(p.Stack) == 0 {
			t.Fatalf("并发上限 %d，panic 错误为 %v", limit, err)
		}
	}
}
