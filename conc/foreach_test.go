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

// cancelOnDoneContext 模拟通过入口检查后、启动 worker 前父 context 取消。
type cancelOnDoneContext struct {
	context.Context
	cancel context.CancelCauseFunc
	cause  error
}

func (c cancelOnDoneContext) Done() <-chan struct{} {
	c.cancel(c.cause)
	return c.Context.Done()
}

func TestForEachStopsSpawningAfterCancel(t *testing.T) {
	items := make([]int, 512)
	cause := errors.New("派发前取消")
	fn := func(context.Context, *int) error {
		t.Error("取消后仍执行了回调")
		return nil
	}
	allocs := testing.AllocsPerRun(5, func() {
		base, cancel := context.WithCancelCause(context.Background())
		defer cancel(nil)
		ctx := cancelOnDoneContext{
			Context: base,
			cancel:  cancel,
			cause:   cause,
		}
		if err := ForEach(ctx, items, len(items), fn); err != cause {
			t.Fatalf("期望返回 %v，得到 %v", cause, err)
		}
	})
	// 未早停时每次 wg.Go 都会分配包装闭包，512 并发至少分配 511 次以上。
	if allocs >= float64(len(items)) {
		t.Fatalf("取消后仍启动全部 worker，%d 并发分配 %.0f 次", len(items), allocs)
	}
}

func TestForEachEarlyStopCompletesAllItems(t *testing.T) {
	items := make([]int, 128)
	for round := 1; round <= 5; round++ {
		if err := ForEach(t.Context(), items, 64, func(_ context.Context, item *int) error {
			*item++
			return nil
		}); err != nil {
			t.Fatalf("第 %d 轮失败: %v", round, err)
		}
		for i, got := range items {
			if got != round {
				t.Fatalf("第 %d 轮第 %d 项被处理 %d 次", round, i, got)
			}
		}
	}
}
