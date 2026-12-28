package conc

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
	if !results["first"].Started || !results["second"].Started || results["first"].Duration <= 0 || results["second"].Duration <= 0 {
		t.Fatalf("已执行任务缺少耗时 = %v", results)
	}
}

func TestRunNamedSeparatesTotalAndTaskDuration(t *testing.T) {
	taskErr := errors.New("部分失败")
	started := make(chan string, 1)
	release := make(chan struct{})
	var first atomic.Bool
	task := func(name string) Task {
		return func(context.Context) (any, error) {
			if first.CompareAndSwap(false, true) {
				started <- name
				<-release
				return "部分结果", taskErr
			}
			return 2, nil
		}
	}
	type outcome struct {
		report Report
		err    error
	}
	done := make(chan outcome, 1)
	go func() {
		report, err := RunNamed(context.Background(), map[string]Task{
			"a": task("a"),
			"b": task("b"),
		}, WithLimit(1))
		done <- outcome{report: report, err: err}
	}()
	var firstName string
	select {
	case firstName = <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("首个任务未启动")
	}
	waitStart := time.Now()
	time.Sleep(20 * time.Millisecond)
	waited := time.Since(waitStart)
	close(release)
	var got outcome
	select {
	case got = <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("RunNamed 未返回")
	}
	secondName := "a"
	if firstName == "a" {
		secondName = "b"
	}
	firstResult, secondResult := got.report.Results[firstName], got.report.Results[secondName]
	if !errors.Is(got.err, taskErr) || firstResult.Value != "部分结果" || secondResult.Value != 2 {
		t.Fatalf("报告结果 = %+v, %v", got.report, got.err)
	}
	if !firstResult.Started || !secondResult.Started || firstResult.Duration < waited || secondResult.Duration <= 0 || got.report.Duration < secondResult.Duration+waited {
		t.Fatalf("计时边界错误：总耗时=%s, 首个=%+v, 后续=%+v, 等待=%s", got.report.Duration, firstResult, secondResult, waited)
	}
}

func TestRunNamedLimitOneRunsInCaller(t *testing.T) {
	// panic 堆栈只包含当前 goroutine 的调用链，可验证任务由 RunNamed 同步调用。
	task := func(context.Context) (any, error) { panic("失败") }
	for _, tasks := range []map[string]Task{
		{"a": task},
		{"a": task, "b": task},
	} {
		report, _ := RunNamed(t.Context(), tasks, WithLimit(1))
		for name := range tasks {
			p, ok := report.Results[name].Err.(*PanicError)
			if !ok || !strings.Contains(string(p.Stack), ".RunNamed(") {
				t.Errorf("%d 项任务中，任务 %q 未在调用方执行或未捕获 panic", len(tasks), name)
			}
		}
	}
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
	for name, r := range results {
		if !r.Started || r.Value != name {
			t.Errorf("任务 %q 的结果错误: %+v", name, r)
		}
	}
}

// 用虚拟时钟控制派发期间检查取消状态的时机。
type delayedErrContext struct{ context.Context }

func (c delayedErrContext) Err() error {
	time.Sleep(time.Millisecond)
	return c.Context.Err()
}

func TestRunNamedCanceledBeforeDispatch(t *testing.T) {
	tasks := map[string]Task{
		"invalid": nil,
		"pending": func(context.Context) (any, error) {
			t.Error("取消后仍执行了任务")
			return nil, nil
		},
	}
	for _, tc := range []struct {
		timeout  time.Duration
		wantErr  error
		timedOut bool
	}{
		{time.Hour, context.Canceled, false},
		{time.Millisecond, context.DeadlineExceeded, true},
	} {
		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			report, err := RunNamed(delayedErrContext{ctx}, tasks, WithTimeout(tc.timeout), WithCancelOnError())
			pending, invalid := report.Results["pending"], report.Results["invalid"]
			if len(report.Results) != len(tasks) || pending.Err != tc.wantErr || pending.TimedOut != tc.timedOut || pending.Started || pending.Duration != 0 {
				t.Errorf("时限 %s，取消报告错误: %+v", tc.timeout, report)
			}
			if invalid.Err != ErrNilTask || invalid.Started || invalid.TimedOut || invalid.Duration != 0 {
				t.Errorf("nil 任务状态错误: %+v", invalid)
			}
			if !errors.Is(err, tc.wantErr) || !errors.Is(err, ErrNilTask) || !strings.Contains(err.Error(), `"invalid"`) {
				t.Fatalf("聚合错误丢失任务错误: %v", err)
			}
			if strings.Contains(err.Error(), `"pending"`) == tc.timedOut {
				t.Errorf("只有父级取消应保留 pending 的具名错误: %v", err)
			}
		})
	}
}

func TestRunTasksCanceledBeforeDispatchSkipsWorkerAllocation(t *testing.T) {
	// 模拟入口校验后、派发前发生取消，避开公开入口构造具名错误的分配。
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	items := make([]namedTask, 512)
	for i := range items {
		items[i].fn = func(context.Context) (any, error) {
			t.Error("取消后仍执行了任务")
			return nil, nil
		}
	}
	for _, deadline := range []time.Time{{}, time.Now().Add(time.Hour)} {
		var results []taskState
		allocs := testing.AllocsPerRun(3, func() {
			results = runTasks(ctx, items, 0, deadline, nil)
		})
		if allocs >= float64(len(items)) {
			t.Errorf("取消后仍有逐项调度开销，%d 项分配 %.0f 次", len(items), allocs)
		}
		if len(results) != len(items) {
			t.Fatalf("结果数量 = %d，期望 %d", len(results), len(items))
		}
		for _, r := range results {
			if r.Err != context.Canceled || r.Started || r.TimedOut || r.Duration != 0 {
				t.Fatalf("取消后的结果错误: %+v", r)
			}
		}
	}
}

func TestRunTasksCancelDuringDirectDispatch(t *testing.T) {
	for _, withTimeout := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			items := make([]namedTask, 32)
			items[0].fn = func(context.Context) (any, error) {
				cancel()
				time.Sleep(5 * time.Millisecond)
				return "已完成", nil
			}
			for i := 1; i < len(items); i++ {
				items[i].fn = func(context.Context) (any, error) {
					t.Error("取消后仍启动了其他任务")
					return nil, nil
				}
			}
			start := time.Now()
			var deadline time.Time
			if withTimeout {
				deadline = start.Add(time.Second)
			}
			results := runTasks(delayedErrContext{ctx}, items, 0, deadline, nil)
			if results[0].Value != "已完成" || results[0].Err != nil || results[0].TimedOut {
				t.Fatalf("没有等待在途任务完成: %+v", results[0])
			}
			// 即使有整体超时，也不应等待未派发任务的完成通知。
			if time.Since(start) >= time.Duration(len(items))*time.Millisecond {
				t.Fatalf("取消后仍在派发或等待未启动任务，耗时 %s", time.Since(start))
			}
			for _, r := range results[1:] {
				if r.Started || r.TimedOut || r.Err != context.Canceled {
					t.Fatalf("取消后的结果错误: %+v", r)
				}
			}
		})
	}
}

func TestRunLimitedTasksStopDispatchAfterFailure(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	failure := errors.New("首项失败")
	items := make([]namedTask, 32)
	items[0].fn = func(context.Context) (any, error) {
		return "部分结果", failure
	}
	// 最后一项留作 nil，确保批量补齐时仍能区分无效任务。
	for i := 1; i < len(items)-1; i++ {
		items[i].fn = func(context.Context) (any, error) {
			t.Error("首项失败后仍执行了任务")
			return nil, nil
		}
	}
	var signals atomic.Int32
	results := runTasks(ctx, items, 1, time.Time{}, func() {
		signals.Add(1)
		cancel()
	})
	if signals.Load() != 1 || results[0].Err != failure || results[0].Value != "部分结果" || !results[0].Started {
		t.Errorf("取消次数=%d，首项结果=%+v", signals.Load(), results[0])
	}
	for i := 1; i < len(items); i++ {
		want := context.Canceled
		if items[i].fn == nil {
			want = ErrNilTask
		}
		if r := results[i]; r.Err != want || r.Started || r.TimedOut || r.Duration != 0 {
			t.Errorf("未派发任务 %d 状态错误: %+v", i, r)
		}
	}
}

func TestRunLimitedTasksCancelWithWorkInFlight(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		failure := errors.New("首项失败")
		started := make(chan struct{})
		items := []namedTask{
			{fn: func(context.Context) (any, error) {
				<-started
				return nil, failure
			}},
			{fn: func(ctx context.Context) (any, error) {
				close(started)
				<-ctx.Done()
				return "已完成", nil
			}},
			{fn: func(context.Context) (any, error) { return nil, nil }},
			{},
		}
		results := runTasks(ctx, items, 2, time.Time{}, cancel)
		if results[0].Err != failure || results[1].Value != "已完成" || results[1].Err != nil {
			t.Fatalf("在途任务结果错误: %+v", results[:2])
		}
		if results[2].Started || results[2].Err != context.Canceled || results[3].Started || results[3].Err != ErrNilTask {
			t.Fatalf("未领取的任务结果错误: %+v", results[2:])
		}
	})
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
	if !firstResult.Started || firstResult.Duration <= 0 || secondResult.Started || secondResult.Duration != 0 {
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
	if !completed.Started || completed.TimedOut || completed.Value != "部分结果" || !errors.Is(completed.Err, failure) || completed.Duration <= 0 {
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

func TestRunNamedTimeoutKeepsNilTask(t *testing.T) {
	report, err := RunNamed(t.Context(), map[string]Task{
		"invalid": nil,
	}, WithTimeout(time.Nanosecond))
	r := report.Results["invalid"]
	if r.Err != ErrNilTask || r.Started || r.TimedOut || r.Duration != 0 || r.Value != nil {
		t.Errorf("nil 任务状态错误: %+v", r)
	}
	if !errors.Is(err, ErrNilTask) || !strings.Contains(err.Error(), `"invalid"`) || errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("只有 nil 任务时应只保留具名错误: %v", err)
	}
}

func TestRunStateSnapshotNoAllocation(t *testing.T) {
	items := make([]namedTask, 64)
	tasks := make([]taskState, len(items))
	for _, deadline := range []time.Time{{}, time.Now().Add(-time.Second)} {
		state := &runState{deadline: deadline}
		allocs := testing.AllocsPerRun(3, func() {
			state.tasks = tasks
			state.snapshot(items)
		})
		if allocs != 0 {
			t.Errorf("deadline=%v，快照额外分配 %.0f 次", deadline, allocs)
		}
	}
}

func TestRunStateSnapshotDistinguishesNilTaskFromTimeout(t *testing.T) {
	// 模拟任务已经派发，但执行协程尚未登记结果就取得了超时快照。
	items := []namedTask{
		{name: "invalid"},
		{name: "pending", fn: func(context.Context) (any, error) { return nil, nil }},
		{name: "running", fn: func(context.Context) (any, error) { return nil, nil }},
	}
	state := &runState{
		tasks:    make([]taskState, len(items)),
		deadline: time.Now().Add(-time.Second),
	}
	state.tasks[2].Started = true
	snapshot := state.snapshot(items)
	// 模拟任务在快照取出后、报告汇总前返回。
	state.finish(2, Result{Started: true, Value: "迟到", Duration: time.Second})
	report, err := collectResults(items, snapshot)
	invalid := report.Results["invalid"]
	if invalid.Err != ErrNilTask || invalid.Started || invalid.TimedOut || invalid.Duration != 0 {
		t.Errorf("未登记的 nil 任务状态错误: %+v", invalid)
	}
	pending := report.Results["pending"]
	if pending.Err != context.DeadlineExceeded || pending.Started || !pending.TimedOut || pending.Duration != 0 {
		t.Errorf("未启动的有效任务状态错误: %+v", pending)
	}
	running := report.Results["running"]
	if running.Err != context.DeadlineExceeded || !running.Started || !running.TimedOut || running.Duration != 0 || running.Value != nil {
		t.Errorf("迟到结果修改了快照: %+v", running)
	}
	if !errors.Is(err, ErrNilTask) || !strings.Contains(err.Error(), `"invalid"`) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("应同时保留具名的 nil 任务错误和整体超时: %v", err)
	}
}

func TestRunTaskOverallTimeoutBeforeStart(t *testing.T) {
	// 模拟已派发的任务在执行前到期，分别覆盖 context 尚未通知和已通知两种情况。
	deadline := time.Now().Add(-time.Second)
	expired, cancel := context.WithDeadline(context.Background(), deadline)
	defer cancel()
	fn := func(context.Context) (any, error) {
		t.Error("整体超时后仍执行了任务")
		return nil, nil
	}
	items := []namedTask{
		{name: "beforeSignal", fn: fn},
		{name: "afterSignal", fn: fn},
	}
	state := &runState{
		tasks:    make([]taskState, len(items)),
		deadline: deadline,
	}
	for i, ctx := range []context.Context{context.Background(), expired} {
		runTask(ctx, taskJob{index: i, item: items[i]}, nil, state)
	}
	report, err := collectResults(items, state.snapshot(items))
	for _, item := range items {
		r := report.Results[item.name]
		if r.Started || !r.TimedOut || r.Duration != 0 || r.Err != context.DeadlineExceeded {
			t.Errorf("任务 %q 的超时状态错误: %+v", item.name, r)
		}
	}
	joined, ok := err.(interface{ Unwrap() []error })
	if !ok || len(joined.Unwrap()) != 1 || joined.Unwrap()[0] != context.DeadlineExceeded {
		t.Fatalf("整体超时应只汇总一次: %v", err)
	}
}

func TestRunNamedDeadlineExceededBeforeOverallTimeout(t *testing.T) {
	parent, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()
	for _, tc := range []struct {
		ctx         context.Context
		wantStarted bool
	}{
		{parent, false},
		{context.Background(), true},
	} {
		report, err := RunNamed(tc.ctx, map[string]Task{
			"task": func(context.Context) (any, error) {
				return nil, context.DeadlineExceeded
			},
		}, WithTimeout(time.Hour))
		r := report.Results["task"]
		if r.Started != tc.wantStarted || r.TimedOut || r.Err != context.DeadlineExceeded {
			t.Errorf("整体时限未到，期望 Started=%t，得到 %+v", tc.wantStarted, r)
		}
		if !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), `"task"`) {
			t.Errorf("父级或任务自身超时应保留任务名和错误链: %v", err)
		}
	}
}

func TestRunTasksExpiredDeadlineSkipsWorkerAllocation(t *testing.T) {
	// 直接传入已过期的截止时间，避免用机器负载敏感的短时限判断是否预建了全部协程。
	items := make([]namedTask, 512)
	for i := range items {
		items[i].fn = func(context.Context) (any, error) {
			t.Error("截止后仍执行了任务")
			return nil, nil
		}
	}
	deadline := time.Now().Add(-time.Second)
	var results []taskState
	allocs := testing.AllocsPerRun(3, func() {
		results = runTasks(context.Background(), items, 0, deadline, nil)
	})
	// 允许任务状态等批量分配，逐项创建协程则至少每项分配一次。
	if allocs >= float64(len(items)) {
		t.Fatalf("截止后仍有逐项调度开销，%d 个任务分配 %.0f 次", len(items), allocs)
	}
	if len(results) != len(items) {
		t.Fatalf("结果数量 = %d，期望 %d", len(results), len(items))
	}
	for _, result := range results {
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
	items := []namedTask{{name: "late"}}
	report, err := collectResults(items, state.snapshot(items))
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

func TestRunNamedTimeoutSignalsDeadlineExceeded(t *testing.T) {
	for _, failFast := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			opts := []Option{WithTimeout(time.Second)}
			if failFast {
				opts = append(opts, WithCancelOnError())
			}
			observed := make(chan error, 1)
			_, err := RunNamed(t.Context(), map[string]Task{
				"wait": func(ctx context.Context) (any, error) {
					<-ctx.Done()
					observed <- ctx.Err()
					return nil, ctx.Err()
				},
			}, opts...)
			if got := <-observed; got != context.DeadlineExceeded || !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("失败取消=%t，任务收到 %v，汇总错误 %v", failFast, got, err)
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

func TestRunTasksTimeoutDuringFailureCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		failure := errors.New("任务失败")
		items := []namedTask{{
			name: "failed",
			fn: func(context.Context) (any, error) {
				time.Sleep(time.Millisecond)
				return "部分结果", failure
			},
		}}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		release := make(chan struct{})
		defer close(release)
		// 取消信号已发出，但取消函数尚未返回，此时整体时限到达并取得快照。
		results := runTasks(ctx, items, 0, time.Now().Add(time.Second), func() {
			cancel()
			<-release
		})
		report, err := collectResults(items, results)
		r := report.Results["failed"]
		if ctx.Err() != context.Canceled || !r.Started || r.TimedOut || r.Duration != time.Millisecond {
			t.Errorf("取消期间的任务状态错误: ctx=%v, result=%+v", ctx.Err(), r)
		}
		if r.Value != "部分结果" || r.Err != failure || !errors.Is(err, failure) || errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("已返回的失败结果被整体超时覆盖: result=%+v, err=%v", r, err)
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
		"panic": func(context.Context) (any, error) { panic("boom") },
		"ok":    func(context.Context) (any, error) { return "ok", nil },
	})
	results := report.Results
	var panicErr *PanicError
	if !errors.As(err, &panicErr) || panicErr.TaskName != "panic" || panicErr.Value != "boom" || len(panicErr.Stack) == 0 {
		t.Fatalf("panic 错误 = %v", err)
	}
	if !errors.As(results["panic"].Err, &panicErr) || results["ok"].Value != "ok" {
		t.Fatalf("panic 后的结果 = %v", results)
	}
	if !results["panic"].Started || results["panic"].Duration <= 0 {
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
