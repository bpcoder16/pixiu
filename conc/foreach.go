package conc

import (
	"context"
	"runtime/debug"
	"strconv"
	"sync"
	"sync/atomic"
)

// ForEach 最多并发执行 limit 个 fn，传入原切片中各元素的地址。单项或 limit 为 1 时直接串行处理。
// 观察到取消后停止领取工作，等待在途回调结束，返回首次触发取消的错误或父 context 的取消原因。
// 已有写入不回滚。调用方须独占切片，回调须响应取消并自行同步共享数据，不得调用 runtime.Goexit。
// 回调 panic 转为 *PanicError，TaskName 为从 0 开始的十进制索引。
func ForEach[T any](ctx context.Context, items []T, limit int, fn func(context.Context, *T) error) error {
	if ctx == nil {
		return ErrInvalidContext
	}
	if limit <= 0 {
		return ErrInvalidLimit
	}
	if fn == nil {
		return ErrNilTask
	}
	if len(items) == 0 {
		return nil
	}
	if err := context.Cause(ctx); err != nil {
		return err
	}
	if limit == 1 || len(items) == 1 {
		for i := range items {
			err := callItem(ctx, i, &items[i], fn)
			if cause := context.Cause(ctx); cause != nil {
				return cause
			}
			if err != nil {
				return err
			}
		}
		return nil
	}

	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	n := uint64(len(items))
	var next atomic.Uint64
	work := func() {
		for ctx.Err() == nil {
			i := next.Add(1) - 1
			if i >= uint64(len(items)) {
				return
			}
			if err := callItem(ctx, int(i), &items[i], fn); err != nil {
				cancel(err)
				return
			}
		}
	}
	// 调用方也处理任务，额外 goroutine 数量只与并发上限和元素数的较小值有关。
	var wg sync.WaitGroup
	for range min(limit, len(items)) - 1 {
		if ctx.Err() != nil || next.Load() >= n {
			break
		}
		wg.Go(work)
	}
	work()
	wg.Wait()
	return context.Cause(ctx)
}

func callItem[T any](ctx context.Context, i int, item *T, fn func(context.Context, *T) error) (err error) {
	defer func() {
		if v := recover(); v != nil {
			err = &PanicError{
				TaskName: strconv.Itoa(i),
				Value:    v,
				Stack:    debug.Stack(),
			}
		}
	}()
	return fn(ctx, item)
}
