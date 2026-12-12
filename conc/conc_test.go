package conc

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func TestRunNamedWaitsAndKeepsPartialResults(t *testing.T) {
	failed := errors.New("查询失败")
	release := make(chan struct{})
	started := make(chan struct{})
	done := make(chan struct{})
	var report Report
	var err error
	go func() {
		report, err = RunNamed(context.Background(), map[string]Task{
			"first": func(context.Context) (any, error) {
				<-started
				return "部分结果", failed
			},
			"second": func(ctx context.Context) (any, error) {
				close(started)
				<-release
				if ctx.Err() != nil {
					return nil, ctx.Err()
				}
				return 2, nil
			},
		})
		close(done)
	}()
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("并发任务未启动")
	}
	select {
	case <-done:
		t.Fatal("未等待第二个任务")
	default:
	}
	close(release)
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("RunNamed 未返回")
	}
	results := report.Results
	if !errors.Is(err, failed) || !strings.Contains(err.Error(), "first") {
		t.Fatalf("聚合错误 = %v，缺少任务名或原始错误", err)
	}
	if results["first"].Value != "部分结果" || !errors.Is(results["first"].Err, failed) {
		t.Fatalf("first 结果 = %+v", results["first"])
	}
	if results["second"].Value != 2 || results["second"].Err != nil {
		t.Fatalf("second 结果 = %+v", results["second"])
	}
	if !results["first"].Started || !results["second"].Started {
		t.Fatalf("已执行任务缺少启动标记 = %v", results)
	}
}

func TestRunNamedSeparatesTotalAndTaskDuration(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		taskErr := errors.New("部分失败")
		report, err := RunNamed(t.Context(), map[string]Task{
			"partial": func(context.Context) (any, error) {
				time.Sleep(20 * time.Millisecond)
				return "部分结果", taskErr
			},
			"ok": func(context.Context) (any, error) {
				time.Sleep(time.Millisecond)
				return 2, nil
			},
		}, WithLimit(1))
		partial, ok := report.Results["partial"], report.Results["ok"]
		if !errors.Is(err, taskErr) || partial.Value != "部分结果" || ok.Value != 2 {
			t.Fatalf("报告结果 = %+v, %v", report, err)
		}
		// 串行执行的总耗时包含两项工作，单项耗时不含等待另一项的时间。
		if !partial.Started || !ok.Started || partial.Duration != 20*time.Millisecond ||
			ok.Duration != time.Millisecond || report.Duration != 21*time.Millisecond {
			t.Fatalf("计时边界错误: %+v", report)
		}
	})
}

func TestRunNamedDirectScheduling(t *testing.T) {
	for _, tc := range []struct {
		name string
		opts []Option
	}{
		{"默认", nil},
		{"限额等于任务数", []Option{WithLimit(3)}},
		{"限额大于任务数", []Option{WithLimit(4)}},
		{"整体超时", []Option{WithTimeout(5 * time.Second)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			started := make(chan struct{}, 3)
			release := make(chan struct{})
			unblock := sync.OnceFunc(func() { close(release) })
			defer unblock()
			tasks := make(map[string]Task)
			for _, name := range []string{"a", "b", "c"} {
				tasks[name] = func(context.Context) (any, error) {
					started <- struct{}{}
					<-release
					return name, nil
				}
			}

			done := make(chan struct{})
			var report Report
			var err error
			go func() {
				report, err = RunNamed(t.Context(), tasks, tc.opts...)
				close(done)
			}()
			// 全部任务进入屏障后再放行，避免依赖任务顺序或调度速度。
			timer := time.NewTimer(3 * time.Second)
			defer timer.Stop()
			for range tasks {
				select {
				case <-started:
				case <-timer.C:
					t.Fatal("任务未能全部并发启动")
				}
			}
			select {
			case <-done:
				t.Fatal("任务尚未结束就返回了报告")
			default:
			}
			unblock()
			select {
			case <-done:
			case <-timer.C:
				t.Fatal("任务完成后仍未返回报告")
			}
			if err != nil || len(report.Results) != len(tasks) {
				t.Fatalf("RunNamed = %+v, %v", report, err)
			}
			for name := range tasks {
				if r := report.Results[name]; !r.Started || r.TimedOut || r.Err != nil || r.Value != name {
					t.Fatalf("任务 %q 结果错误: %+v", name, r)
				}
			}
		})
	}
}

func TestRunNamedLimitsActiveTasks(t *testing.T) {
	started := make(chan string, 3)
	release := make(chan struct{})
	fn := func(name string) Task {
		return func(context.Context) (any, error) {
			started <- name
			<-release
			return name, nil
		}
	}
	done := make(chan struct{})
	var report Report
	var err error
	go func() {
		report, err = RunNamed(context.Background(), map[string]Task{
			"a": fn("a"), "b": fn("b"), "c": fn("c"),
		}, WithLimit(2))
		close(done)
	}()
	for range 2 {
		select {
		case <-started:
		case <-time.After(3 * time.Second):
			t.Fatal("前两个任务未启动")
		}
	}
	select {
	case name := <-started:
		t.Fatalf("超出限额启动任务 %q", name)
	default:
	}
	close(release)
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("RunNamed 未返回")
	}
	results := report.Results
	if err != nil || len(results) != 3 {
		t.Fatalf("RunNamed = %v, %v", results, err)
	}
}

func TestRunNamedLimitedRunsEachTaskOnce(t *testing.T) {
	const size = 1024
	calls := make([]atomic.Int32, size)
	tasks := make(map[string]Task, size)
	for i := range size {
		tasks[strconv.Itoa(i)] = func(context.Context) (any, error) {
			calls[i].Add(1)
			return i, nil
		}
	}
	for _, limit := range []int{8, size - 1} {
		for i := range calls {
			calls[i].Store(0)
		}
		report, err := RunNamed(t.Context(), tasks, WithLimit(limit))
		if err != nil || len(report.Results) != size {
			t.Fatalf("限额 %d，结果数量 %d，错误 %v", limit, len(report.Results), err)
		}
		for i := range size {
			r := report.Results[strconv.Itoa(i)]
			if n := calls[i].Load(); n != 1 || !r.Started || r.Value != i {
				t.Fatalf("限额 %d，任务 %d 执行 %d 次，结果 %+v", limit, i, n, r)
			}
		}
	}
}

func TestRunNamedHighLimitReachesCapacity(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const limit = 128
		var started atomic.Int32
		release := make(chan struct{})
		tasks := make(map[string]Task, limit+1)
		for i := range limit + 1 {
			tasks[strconv.Itoa(i)] = func(context.Context) (any, error) {
				started.Add(1)
				<-release
				return nil, nil
			}
		}
		done := make(chan error, 1)
		go func() {
			_, err := RunNamed(t.Context(), tasks, WithLimit(limit))
			done <- err
		}()
		synctest.Wait()
		if n := started.Load(); n != limit {
			t.Errorf("阻塞期间启动 %d 项，期望 %d 项", n, limit)
		}
		close(release)
		if err := <-done; err != nil || started.Load() != limit+1 {
			t.Fatalf("解除阻塞后启动 %d 项，错误 %v", started.Load(), err)
		}
	})
}

func TestRunNamedAlreadyCanceled(t *testing.T) {
	ctx, cancel := context.WithCancelCause(t.Context())
	cancel(errors.New("请求终止"))
	tasks := map[string]Task{
		"nil": nil,
		"valid": func(context.Context) (any, error) {
			t.Error("父 context 已取消，不应启动任务")
			return nil, nil
		},
	}
	for _, opts := range [][]Option{
		nil,
		{WithLimit(1), WithCancelOnError()},
		{WithTimeout(time.Minute)},
		{WithTimeout(time.Minute), WithCancelOnError()},
	} {
		report, err := RunNamed(ctx, tasks, opts...)
		if len(report.Results) != 2 || !errors.Is(err, context.Canceled) || !errors.Is(err, ErrNilTask) {
			t.Fatalf("未保留取消和 nil 任务错误: %+v, %v", report, err)
		}
		for name, want := range map[string]error{"nil": ErrNilTask, "valid": context.Canceled} {
			if r := report.Results[name]; r != (Result{Err: want}) {
				t.Fatalf("任务 %q 应跳过并返回 %v，实际 %+v", name, want, r)
			}
		}
	}
}

func TestRunNamedAlreadyExpiredParent(t *testing.T) {
	parent, cancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer cancel()
	report, err := RunNamed(parent, map[string]Task{
		"nil": nil,
		"valid": func(context.Context) (any, error) {
			t.Error("父级已超时，不应启动任务")
			return nil, nil
		},
	}, WithTimeout(time.Minute), WithCancelOnError())
	if !errors.Is(err, context.DeadlineExceeded) || !errors.Is(err, ErrNilTask) ||
		report.Results["valid"] != (Result{Err: context.DeadlineExceeded}) ||
		report.Results["nil"] != (Result{Err: ErrNilTask}) {
		t.Fatalf("父级超时不应标记为整体超时: %+v, %v", report, err)
	}
}

func TestRunTasksCanceledWithExpiredDeadline(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	items := []namedTask{
		{name: "nil"},
		{
			name: "valid",
			fn: func(context.Context) (any, error) {
				t.Error("整体时限已耗尽，不应启动任务")
				return nil, nil
			},
		},
	}
	results := runTasks(ctx, items, 0, time.Now().Add(-time.Second), nil)
	report, err := collectResults(items, results)
	r := report.Results["valid"]
	if r.Started || !r.TimedOut || r.Err != context.DeadlineExceeded || r.Duration != 0 ||
		report.Results["nil"] != (Result{Err: ErrNilTask}) || !errors.Is(err, ErrNilTask) ||
		!errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		t.Fatalf("整体时限耗尽时的错误优先级不正确: %+v, %v", report, err)
	}
}

func TestRunTasksAlreadyCanceledSkipsWorkerAllocation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	items := make([]namedTask, 512)
	for i := range items {
		items[i].fn = func(context.Context) (any, error) {
			t.Error("不应启动任务")
			return nil, nil
		}
	}
	// 只测调度阶段，排除聚合错误时逐项包装任务名的分配。
	for _, deadline := range []time.Time{{}, time.Now().Add(time.Minute)} {
		allocs := testing.AllocsPerRun(3, func() {
			runTasks(ctx, items, 0, deadline, nil)
		})
		if allocs >= float64(len(items)) {
			t.Fatalf("截止时间 %v，取消后 %d 个任务仍分配 %.0f 次", deadline, len(items), allocs)
		}
	}
}

type cancelDuringDispatch struct {
	context.Context
	cancel context.CancelFunc
	checks atomic.Int32
}

func (c *cancelDuringDispatch) Err() error {
	// 放过前两次检查。派发方和执行方可能同时检查，后续检查都须等取消生效。
	if c.checks.Add(1) >= 3 {
		c.cancel()
	}
	return c.Context.Err()
}

func TestRunTasksStopsDispatchOnCancel(t *testing.T) {
	const size = 512
	items := make([]namedTask, size)
	for i := range size - 1 {
		items[i].fn = func(ctx context.Context) (any, error) {
			return nil, ctx.Err()
		}
	}
	// 最后一项为 nil，批量跳过时仍须保留它自己的错误。
	for _, tc := range []struct {
		name     string
		limit    int
		deadline time.Time
	}{
		{name: "直接派发"},
		{name: "限流", limit: 1},
		{name: "整体超时", deadline: time.Now().Add(time.Minute)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			parent, cancel := context.WithCancel(t.Context())
			defer cancel()
			ctx := &cancelDuringDispatch{
				Context: parent,
				cancel:  cancel,
			}
			results := runTasks(ctx, items, tc.limit, tc.deadline, nil)
			if n := ctx.checks.Load(); n >= size {
				t.Errorf("取消后仍逐项调度，%d 项检查了 %d 次", size, n)
			}
			for i, r := range results {
				want := context.Canceled
				if i == size-1 {
					want = ErrNilTask
				}
				if !r.resultRecorded || r.result.Err != want || r.result.TimedOut {
					t.Fatalf("第 %d 项的取消结果错误: %+v", i, r)
				}
			}
		})
	}
}

func TestRunNamedSkipsPendingTasksAfterCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	started := make(chan string, 1)
	var first atomic.Bool
	var pendingCalled atomic.Bool
	task := func(name string) Task {
		return func(taskCtx context.Context) (any, error) {
			if first.CompareAndSwap(false, true) {
				started <- name
				<-taskCtx.Done()
				return nil, taskCtx.Err()
			}
			pendingCalled.Store(true)
			return nil, nil
		}
	}
	done := make(chan struct{})
	var report Report
	var err error
	go func() {
		report, err = RunNamed(ctx, map[string]Task{
			"a": task("a"),
			"b": task("b"),
		}, WithLimit(1))
		close(done)
	}()
	var firstName string
	select {
	case firstName = <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("首个任务未启动")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("取消后 RunNamed 未返回")
	}
	results := report.Results
	if pendingCalled.Load() {
		t.Fatal("取消后仍执行等待中的任务")
	}
	secondName := "a"
	if firstName == "a" {
		secondName = "b"
	}
	firstResult, secondResult := results[firstName], results[secondName]
	if len(results) != 2 || !errors.Is(firstResult.Err, context.Canceled) || !errors.Is(secondResult.Err, context.Canceled) || !errors.Is(err, context.Canceled) {
		t.Fatalf("取消结果 = %v, %v", results, err)
	}
	if !firstResult.Started || secondResult.Started || secondResult.Duration != 0 {
		t.Fatalf("取消后的任务耗时 = %v", results)
	}
}

func TestRunNamedCancelOnErrorModes(t *testing.T) {
	for _, tc := range []struct {
		name        string
		opts        []Option
		wantCalls   int32
		wantSkipped int
	}{
		{name: "默认继续", opts: []Option{WithLimit(1)}, wantCalls: 2},
		{name: "失败取消", opts: []Option{WithLimit(1), WithCancelOnError()}, wantCalls: 1, wantSkipped: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			failure := errors.New("任务失败")
			var calls atomic.Int32
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			task := func(context.Context) (any, error) {
				if calls.Add(1) == 1 {
					return "部分结果", failure
				}
				return "成功", nil
			}
			report, err := RunNamed(ctx, map[string]Task{"a": task, "b": task}, tc.opts...)
			if calls.Load() != tc.wantCalls || !errors.Is(err, failure) || len(report.Results) != 2 || ctx.Err() != nil {
				t.Fatalf("调用数=%d, 报告=%+v, 错误=%v", calls.Load(), report, err)
			}
			var failed, succeeded, skipped int
			for _, result := range report.Results {
				switch {
				case errors.Is(result.Err, failure):
					if !result.Started || result.Value != "部分结果" {
						t.Fatalf("失败任务结果=%+v", result)
					}
					failed++
				case errors.Is(result.Err, context.Canceled):
					if result.Started || result.Duration != 0 {
						t.Fatalf("跳过任务结果=%+v", result)
					}
					skipped++
				case result.Err == nil:
					if !result.Started || result.Value != "成功" {
						t.Fatalf("成功任务结果=%+v", result)
					}
					succeeded++
				default:
					t.Fatalf("意外的任务结果=%+v", result)
				}
			}
			if failed != 1 || skipped != tc.wantSkipped || succeeded != 1-tc.wantSkipped {
				t.Fatalf("失败=%d, 成功=%d, 跳过=%d", failed, succeeded, skipped)
			}
		})
	}
}

func TestRunNamedCancelOnErrorSignalsRunningTasksAndWaits(t *testing.T) {
	failure := errors.New("任务失败")
	otherStarted := make(chan struct{})
	failNow := make(chan struct{})
	cancelSeen := make(chan struct{})
	release := make(chan struct{})
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	type outcome struct {
		report Report
		err    error
	}
	done := make(chan outcome, 1)
	go func() {
		report, err := RunNamed(context.Background(), map[string]Task{
			"failed": func(context.Context) (any, error) {
				<-failNow
				return "部分结果", failure
			},
			"other": func(ctx context.Context) (any, error) {
				close(otherStarted)
				<-ctx.Done()
				close(cancelSeen)
				<-release
				return nil, ctx.Err()
			},
		}, WithCancelOnError())
		done <- outcome{report: report, err: err}
	}()
	select {
	case <-otherStarted:
	case <-time.After(3 * time.Second):
		t.Fatal("另一个任务未启动")
	}
	close(failNow)
	select {
	case <-cancelSeen:
	case <-time.After(3 * time.Second):
		t.Fatal("失败后未通知运行中的任务取消")
	}
	select {
	case <-done:
		t.Fatal("运行中的任务尚未返回，RunNamed 已提前返回")
	default:
	}
	close(release)
	select {
	case got := <-done:
		if !errors.Is(got.err, failure) || !errors.Is(got.err, context.Canceled) || got.report.Results["failed"].Value != "部分结果" || !got.report.Results["other"].Started || !errors.Is(got.report.Results["other"].Err, context.Canceled) {
			t.Fatalf("取消后的报告=%+v, 错误=%v", got.report, got.err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("运行中的任务结束后 RunNamed 未返回")
	}
}

func TestRunNamedCancelOnErrorHandlesPanicAndNilTask(t *testing.T) {
	for _, tc := range []struct {
		name    string
		badTask Task
		wantErr error
	}{
		{name: "panic", badTask: func(context.Context) (any, error) { panic("boom") }},
		{name: "nil", badTask: nil, wantErr: ErrNilTask},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			report, err := RunNamed(ctx, map[string]Task{
				"bad": tc.badTask,
				"other": func(ctx context.Context) (any, error) {
					<-ctx.Done()
					return nil, ctx.Err()
				},
			}, WithCancelOnError())
			if !errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || !errors.Is(report.Results["other"].Err, context.Canceled) || len(report.Results) != 2 {
				t.Fatalf("取消报告=%+v, 错误=%v", report, err)
			}
			if tc.wantErr != nil {
				if !errors.Is(err, tc.wantErr) || !errors.Is(report.Results["bad"].Err, tc.wantErr) {
					t.Fatalf("失败任务结果=%+v, 错误=%v", report.Results["bad"], err)
				}
			} else {
				var panicErr *PanicError
				if !errors.As(err, &panicErr) || panicErr.TaskName != "bad" {
					t.Fatalf("panic 错误=%v", err)
				}
			}
		})
	}
}

func TestRunNamedTimeoutSignalsDeadlineExceeded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// 回调收到通知后保持在途，使快照和回调观察到的超时原因可以独立验证。
		for range 32 {
			observed := make(chan error, 1)
			release := make(chan struct{})
			report, err := RunNamed(t.Context(), map[string]Task{
				"slow": func(ctx context.Context) (any, error) {
					<-ctx.Done()
					observed <- ctx.Err()
					<-release
					return nil, ctx.Err()
				},
			}, WithTimeout(time.Second))
			close(release)
			r := report.Results["slow"]
			if !r.Started || !r.TimedOut || r.Err != context.DeadlineExceeded || !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("整体超时报告错误: %+v, %v", report, err)
			}
			if got := <-observed; got != context.DeadlineExceeded {
				t.Fatalf("整体超时回调收到 %v", got)
			}
		}
	})
}

func TestRunNamedTimeoutReturnsFrozenPartialReport(t *testing.T) {
	failure := errors.New("已完成任务失败")
	started := make(chan struct{})
	finished := make(chan struct{})
	release := make(chan struct{})
	taskDone := make(chan struct{})
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	type outcome struct {
		report Report
		err    error
	}
	done := make(chan outcome, 1)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		report, err := RunNamed(ctx, map[string]Task{
			"finished": func(context.Context) (any, error) {
				close(finished)
				return "部分结果", failure
			},
			"slow": func(context.Context) (any, error) {
				<-finished
				close(started)
				<-release // 故意忽略 context，验证超时不会等待运行中的任务。
				close(taskDone)
				return "超时后结果", nil
			},
		}, WithTimeout(500*time.Millisecond))
		done <- outcome{report: report, err: err}
	}()
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("运行中任务未在超时前启动")
	}
	var got outcome
	select {
	case got = <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("超时后 RunNamed 未及时返回")
	}
	if ctx.Err() != nil || !errors.Is(got.err, failure) || !errors.Is(got.err, context.DeadlineExceeded) || len(got.report.Results) != 2 {
		t.Fatalf("报告=%+v, 错误=%v", got.report, got.err)
	}
	completed := got.report.Results["finished"]
	if !completed.Started || completed.TimedOut || completed.Value != "部分结果" || !errors.Is(completed.Err, failure) {
		t.Fatalf("已完成任务结果=%+v", completed)
	}
	running := got.report.Results["slow"]
	if !running.Started || !running.TimedOut || !errors.Is(running.Err, context.DeadlineExceeded) || running.Value != nil || running.Duration != 0 {
		t.Fatalf("运行中任务结果=%+v", running)
	}
	close(release)
	select {
	case <-taskDone:
	case <-time.After(3 * time.Second):
		t.Fatal("解除阻塞后任务未返回")
	}
	if result := got.report.Results["slow"]; !result.TimedOut || result.Value != nil || !errors.Is(result.Err, context.DeadlineExceeded) {
		t.Fatalf("超时报告被后台任务改动: %+v", result)
	}
}

func TestRunNamedTimeoutKeepsUnstartedNames(t *testing.T) {
	var called atomic.Bool
	report, err := RunNamed(context.Background(), map[string]Task{
		"pending": func(context.Context) (any, error) {
			called.Store(true)
			return nil, nil
		},
	}, WithTimeout(time.Nanosecond))
	result := report.Results["pending"]
	if called.Load() || len(report.Results) != 1 || !result.TimedOut || result.Started || !errors.Is(result.Err, context.DeadlineExceeded) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("未启动任务报告=%+v, 错误=%v, 调用=%v", report, err, called.Load())
	}
}

func TestRunNamedTimeoutKeepsNilTaskError(t *testing.T) {
	report, err := RunNamed(t.Context(), map[string]Task{
		"nil": nil,
		"pending": func(context.Context) (any, error) {
			t.Error("时限耗尽后不应调用任务")
			return nil, nil
		},
	}, WithTimeout(time.Nanosecond))
	r := report.Results["nil"]
	if r.Err != ErrNilTask || r.Started || r.TimedOut || r.Duration != 0 ||
		!errors.Is(err, ErrNilTask) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("未保留 nil 任务错误或整体超时: %+v, %v", report, err)
	}
}

func TestRunTaskDeadlineBeforeStart(t *testing.T) {
	deadline := time.Now().Add(-time.Second)
	expired, cancel := context.WithDeadline(t.Context(), deadline)
	defer cancel()
	parent, cancelParent := context.WithDeadline(t.Context(), deadline.Add(-time.Second))
	defer cancelParent()
	for _, tc := range []struct {
		name     string
		ctx      context.Context
		timedOut bool
	}{
		{"派发后时限耗尽", context.Background(), true},
		{"整体超时已通知", expired, true},
		{"父级先超时", parent, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			item := namedTask{
				name: "pending",
				fn: func(context.Context) (any, error) {
					t.Error("不应启动任务")
					return nil, nil
				},
			}
			state := &runState{
				tasks:    make([]taskState, 1),
				deadline: deadline,
			}
			runTask(tc.ctx, taskJob{item: item}, nil, state)
			report, err := collectResults([]namedTask{item}, state.snapshot())
			r := report.Results[item.name]
			if r.Started || r.TimedOut != tc.timedOut || r.Duration != 0 ||
				r.Err != context.DeadlineExceeded || !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("未启动任务的超时状态错误: %+v, %v", r, err)
			}
		})
	}
}

func TestRunTasksExpiredDeadlineSkipsWorkerAllocation(t *testing.T) {
	// 直接传入已过期的截止时间，避免用机器负载敏感的短时限判断是否预建了全部协程。
	items := make([]namedTask, 512)
	for i := range items {
		items[i] = namedTask{
			name: strconv.Itoa(i),
			fn: func(context.Context) (any, error) {
				t.Error("不应启动任务")
				return nil, nil
			},
		}
	}
	deadline := time.Now().Add(-time.Second)
	var results []taskState
	allocs := testing.AllocsPerRun(3, func() {
		results = runTasks(context.Background(), items, 0, deadline, nil)
	})
	// 允许状态和快照等批量分配，逐项创建协程则至少每项分配一次。
	if allocs >= float64(len(items)) {
		t.Fatalf("截止后仍有逐项调度开销，%d 个任务分配 %.0f 次", len(items), allocs)
	}
	if len(results) != len(items) {
		t.Fatalf("结果数量 = %d，期望 %d", len(results), len(items))
	}
	report, _ := collectResults(items, results)
	for _, result := range report.Results {
		if result.Started || !result.TimedOut || !errors.Is(result.Err, context.DeadlineExceeded) {
			t.Fatalf("已过期任务状态错误: %+v", result)
		}
	}
}

func TestRunStateSnapshotKeepsResultFinishedAfterDeadline(t *testing.T) {
	lateErr := errors.New("截止后完成")
	state := &runState{
		tasks:    make([]taskState, 1),
		deadline: time.Now().Add(-time.Second),
	}
	state.finish(0, Result{Value: "已拿到的结果", Err: lateErr, Started: true, Duration: time.Millisecond})
	report, err := collectResults([]namedTask{{name: "late"}}, state.snapshot())
	result := report.Results["late"]
	if !errors.Is(err, lateErr) || !errors.Is(result.Err, lateErr) || result.Value != "已拿到的结果" || !result.Started || result.TimedOut || result.Duration != time.Millisecond {
		t.Fatalf("截止时间后已写入的结果未保留: %+v, 错误=%v", report, err)
	}
}

func TestRunNamedTimeoutCompletesNormally(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	report, err := RunNamed(ctx, map[string]Task{
		"ok": func(taskCtx context.Context) (any, error) {
			if _, ok := taskCtx.Deadline(); !ok {
				return nil, errors.New("任务未收到整体截止时间")
			}
			// 让任务跨过时钟的最小刻度，避免立即返回时测得零耗时。
			time.Sleep(time.Millisecond)
			return 42, nil
		},
	}, WithTimeout(time.Second))
	result := report.Results["ok"]
	if err != nil || ctx.Err() != nil || len(report.Results) != 1 || result.Value != 42 || !result.Started || result.TimedOut || result.Duration <= 0 {
		t.Fatalf("正常完成报告=%+v, 错误=%v", report, err)
	}
}

type blockingTaskError struct {
	formatted chan struct{}
	release   <-chan struct{}
}

func (e *blockingTaskError) Error() string {
	select {
	case e.formatted <- struct{}{}:
	default:
	}
	<-e.release
	return "阻塞的任务错误"
}

func TestRunNamedTimeoutDoesNotFormatTaskError(t *testing.T) {
	for _, panics := range []bool{false, true} {
		name := "error"
		if panics {
			name = "panic"
		}
		t.Run(name, func(t *testing.T) {
			release := make(chan struct{})
			finish := sync.OnceFunc(func() { close(release) })
			defer finish()
			failure := &blockingTaskError{
				formatted: make(chan struct{}, 1),
				release:   release,
			}
			done := make(chan struct{})
			var report Report
			var err error
			go func() {
				defer close(done)
				report, err = RunNamed(context.Background(), map[string]Task{
					"failed": func(context.Context) (any, error) {
						if panics {
							panic(failure)
						}
						return "部分结果", failure
					},
					"slow": func(context.Context) (any, error) {
						<-release // 故意忽略取消，验证超时后的错误汇总仍能返回。
						return nil, nil
					},
				}, WithTimeout(500*time.Millisecond))
			}()
			defer func() {
				finish()
				select {
				case <-done:
				case <-time.After(3 * time.Second):
					t.Error("解除阻塞后 RunNamed 未结束")
				}
			}()
			select {
			case <-done:
			case <-failure.formatted:
				t.Fatal("RunNamed 同步格式化任务错误，可能阻塞整体超时")
			case <-time.After(3 * time.Second):
				t.Fatal("RunNamed 未在整体超时后返回")
			}
			if !errors.Is(err, context.DeadlineExceeded) || !report.Results["slow"].TimedOut {
				t.Fatal("汇总错误或未完成任务丢失超时状态")
			}
			result := report.Results["failed"]
			if !result.Started || result.TimedOut {
				t.Fatal("已完成任务未保留实际状态")
			}
			if panics {
				var panicErr *PanicError
				if !errors.As(err, &panicErr) || panicErr.Value != failure || result.Err != panicErr || len(panicErr.Stack) == 0 {
					t.Fatal("聚合错误未保留原始 PanicError 及堆栈")
				}
			} else {
				var taskErr *blockingTaskError
				if !errors.Is(err, failure) || !errors.As(err, &taskErr) || taskErr != failure || result.Err != failure || result.Value != "部分结果" {
					t.Fatal("聚合错误或任务结果未保留原始错误与部分结果")
				}
			}
			finish()
			message := err.Error()
			if !strings.Contains(message, `conc: 任务 "failed": `) || !strings.Contains(message, "阻塞的任务错误") {
				t.Fatalf("汇总错误丢失任务名或错误文本: %s", message)
			}
		})
	}
}

func TestRunNamedTimeoutPreservesParentCancelWait(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	started := make(chan struct{})
	release := make(chan struct{})
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	type outcome struct {
		report Report
		err    error
	}
	done := make(chan outcome, 1)
	go func() {
		report, err := RunNamed(ctx, map[string]Task{
			"slow": func(taskCtx context.Context) (any, error) {
				close(started)
				<-release
				return nil, taskCtx.Err()
			},
		}, WithTimeout(3*time.Second))
		done <- outcome{report: report, err: err}
	}()
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("任务未启动")
	}
	cancel()
	select {
	case <-done:
		t.Fatal("父 context 取消后不应立即返回")
	default:
	}
	close(release)
	select {
	case got := <-done:
		if !errors.Is(got.err, context.Canceled) || got.report.Results["slow"].TimedOut || !got.report.Results["slow"].Started {
			t.Fatalf("父 context 取消报告=%+v, 错误=%v", got.report, got.err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("任务返回后 RunNamed 未结束")
	}
}

func TestRunNamedParentDeadlineBeforeFailureAndTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		parent, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		failure := errors.New("父级超时后返回的业务错误")
		release := make(chan struct{})
		defer close(release)
		start := time.Now()
		report, err := RunNamed(parent, map[string]Task{
			"failed": func(ctx context.Context) (any, error) {
				<-ctx.Done()
				if ctx.Err() != context.DeadlineExceeded {
					t.Errorf("任务未收到父级超时: %v", ctx.Err())
				}
				return 42, failure
			},
			"slow": func(context.Context) (any, error) {
				<-release
				return nil, nil
			},
		}, WithTimeout(2*time.Second), WithCancelOnError())
		failed, slow := report.Results["failed"], report.Results["slow"]
		if time.Since(start) != 2*time.Second || !errors.Is(err, failure) || !errors.Is(err, context.DeadlineExceeded) ||
			!failed.Started || failed.TimedOut || failed.Value != 42 || failed.Err != failure ||
			!slow.Started || !slow.TimedOut || slow.Err != context.DeadlineExceeded {
			t.Fatalf("父级超时、任务失败和整体超时未正确区分: %+v, %v", report, err)
		}
	})
}

func TestRunTaskLateFailureKeepsDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// 模拟截止已到、超时通知还未送达，此时失败不能抢先发出主动取消。
		deadline := time.Now().Add(time.Second)
		state := &runState{
			tasks:    make([]taskState, 1),
			deadline: deadline,
		}
		failure := errors.New("迟到的失败")
		item := namedTask{
			name: "late",
			fn: func(context.Context) (any, error) {
				time.Sleep(time.Second)
				return nil, failure
			},
		}
		runTask(t.Context(), taskJob{item: item}, func() {
			t.Error("整体截止后仍发出了失败取消")
		}, state)
		if r := state.snapshot()[0].result; !r.Started || r.Err != failure {
			t.Fatalf("未保留快照前的失败结果: %+v", r)
		}
	})
}

func TestRunTasksTimeoutDuringFailureCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		failure := errors.New("部分失败")
		items := []namedTask{{
			name: "failed",
			fn: func(context.Context) (any, error) {
				time.Sleep(time.Millisecond)
				return 42, failure
			},
		}}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		release := make(chan struct{})
		defer close(release)
		// 让取消传播跨过整体截止时间，快照应保留已经返回的任务结果。
		results := runTasks(ctx, items, 0, time.Now().Add(time.Second), func() {
			cancel()
			<-release
		})
		report, err := collectResults(items, results)
		r := report.Results["failed"]
		if ctx.Err() != context.Canceled || !errors.Is(err, failure) || errors.Is(err, context.DeadlineExceeded) ||
			!r.Started || r.TimedOut || r.Value != 42 || r.Err != failure || r.Duration != time.Millisecond {
			t.Fatalf("取消传播期间丢失失败结果: %+v, 错误=%v", r, err)
		}
	})
}

func TestRunNamedTimeoutAfterFailFastCancellation(t *testing.T) {
	failure := errors.New("提前失败")
	otherStarted := make(chan struct{})
	cancelSeen := make(chan struct{})
	release := make(chan struct{})
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	type outcome struct {
		report Report
		err    error
	}
	done := make(chan outcome, 1)
	go func() {
		report, err := RunNamed(context.Background(), map[string]Task{
			"failed": func(context.Context) (any, error) {
				<-otherStarted
				return nil, failure
			},
			"slow": func(ctx context.Context) (any, error) {
				close(otherStarted)
				<-ctx.Done()
				close(cancelSeen)
				<-release
				return nil, ctx.Err()
			},
		}, WithCancelOnError(), WithTimeout(500*time.Millisecond))
		done <- outcome{report: report, err: err}
	}()
	select {
	case <-cancelSeen:
	case <-time.After(3 * time.Second):
		t.Fatal("失败后运行中的任务未收到取消")
	}
	select {
	case <-done:
		t.Fatal("失败取消提前返回，未等待整体超时")
	default:
	}
	select {
	case got := <-done:
		if !errors.Is(got.err, failure) || !errors.Is(got.err, context.DeadlineExceeded) || !got.report.Results["slow"].TimedOut || !got.report.Results["slow"].Started {
			t.Fatalf("失败后整体超时报告=%+v, 错误=%v", got.report, got.err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("整体超时后 RunNamed 未返回")
	}
	close(release)
}

func TestRunNamedRecoversPanic(t *testing.T) {
	report, err := RunNamed(context.Background(), map[string]Task{
		"panic": func(context.Context) (any, error) {
			time.Sleep(time.Millisecond)
			panic("boom")
		},
		"ok": func(context.Context) (any, error) { return "ok", nil },
	})
	results := report.Results
	var panicErr *PanicError
	if !errors.As(err, &panicErr) || panicErr.TaskName != "panic" || panicErr.Value != "boom" || len(panicErr.Stack) == 0 {
		t.Fatalf("panic 错误 = %v", err)
	}
	if !errors.As(results["panic"].Err, &panicErr) || results["ok"].Value != "ok" {
		t.Fatalf("panic 后的结果 = %v", results)
	}
	if !results["panic"].Started || results["panic"].Duration < time.Millisecond {
		t.Fatalf("panic 任务缺少执行耗时: %+v", results["panic"])
	}
}

func TestRunNamedJoinsErrors(t *testing.T) {
	first := errors.New("first error")
	second := errors.New("second error")
	report, err := RunNamed(context.Background(), map[string]Task{
		"b": func(context.Context) (any, error) { return nil, second },
		"a": func(context.Context) (any, error) { return nil, first },
	})
	results := report.Results
	if !errors.Is(err, first) || !errors.Is(err, second) || len(results) != 2 {
		t.Fatalf("聚合结果 = %v, %v", results, err)
	}
	message := err.Error()
	if !strings.Contains(message, `任务 "a"`) || !strings.Contains(message, `任务 "b"`) {
		t.Fatalf("聚合错误缺少任务名: %s", message)
	}
}

func TestRunNamedRejectsInvalidInput(t *testing.T) {
	invalid, err := RunNamed(nil, nil)
	if !errors.Is(err, ErrInvalidContext) || invalid.Results != nil || invalid.Duration != 0 {
		t.Fatalf("nil context 报告 = %+v, %v", invalid, err)
	}
	if _, err := RunNamed(context.Background(), nil, WithLimit(0)); !errors.Is(err, ErrInvalidLimit) {
		t.Fatalf("无效限额错误 = %v", err)
	}
	for _, duration := range []time.Duration{0, -time.Nanosecond} {
		invalid, err := RunNamed(context.Background(), nil, WithTimeout(duration))
		if !errors.Is(err, ErrInvalidTimeout) || invalid.Results != nil || invalid.Duration != 0 {
			t.Fatalf("无效超时 %s 的报告 = %+v, %v", duration, invalid, err)
		}
	}
	for _, opts := range [][]Option{
		{WithLimit(1), WithTimeout(time.Second)},
		{WithTimeout(time.Second), WithLimit(1)},
	} {
		var called atomic.Bool
		invalid, err := RunNamed(context.Background(), map[string]Task{
			"should-not-run": func(context.Context) (any, error) {
				called.Store(true)
				return nil, nil
			},
		}, opts...)
		if !errors.Is(err, ErrTimeoutWithLimit) || invalid.Results != nil || invalid.Duration != 0 || called.Load() {
			t.Fatalf("互斥配置的报告 = %+v, 错误 = %v, 调用 = %v", invalid, err, called.Load())
		}
	}
	report, err := RunNamed(context.Background(), map[string]Task{"nil": nil})
	results := report.Results
	if len(results) != 1 || !errors.Is(err, ErrNilTask) || !errors.Is(results["nil"].Err, ErrNilTask) {
		t.Fatalf("nil 任务结果 = %v, %v", results, err)
	}
	if results["nil"].Started || results["nil"].Duration != 0 {
		t.Fatalf("nil 任务不应有执行耗时: %+v", results["nil"])
	}
	empty, err := RunNamed(context.Background(), nil)
	if err != nil || empty.Results == nil || len(empty.Results) != 0 {
		t.Fatalf("空任务结果 = %v, %v", empty, err)
	}
}

func TestRunTasksSkipRepeatedCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	failure := errors.New("首项失败")
	items := []namedTask{
		{
			name: "failed",
			fn: func(context.Context) (any, error) {
				return nil, failure
			},
		},
		{name: "nil"},
		{
			name: "skipped",
			fn: func(context.Context) (any, error) {
				t.Error("取消后不应调用任务")
				return nil, nil
			},
		},
	}
	// 单个 worker 按顺序领取任务，首项失败后不再重复调用取消函数。
	calls := 0
	results := runTasks(ctx, items, 1, time.Time{}, func() {
		calls++
		cancel()
	})
	report, err := collectResults(items, results)
	if calls != 1 || !errors.Is(err, failure) || !errors.Is(err, ErrNilTask) || !errors.Is(err, context.Canceled) {
		t.Fatalf("取消 %d 次，报告 %+v，错误 %v", calls, report, err)
	}
}
