package conc

import (
	"context"
	"errors"
	"fmt"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"
)

type namedTask struct {
	name string
	fn   Task
}

// taskError 保留原始错误链，延迟格式化以免错误汇总阻塞整体超时。
type taskError struct {
	name string
	err  error
}

func (e *taskError) Error() string {
	return fmt.Sprintf("conc: 任务 %q: %v", e.name, e.err)
}

func (e *taskError) Unwrap() error {
	return e.err
}

type taskJob struct {
	index int
	item  namedTask
}

type taskState struct {
	result   Result
	finished bool
}

type runState struct {
	sync.Mutex
	tasks    []taskState
	deadline time.Time
	closed   bool
}

func (s *runState) start(index int) bool {
	s.Lock()
	defer s.Unlock()
	if s.closed || !time.Now().Before(s.deadline) {
		return false
	}
	s.tasks[index].result.Started = true
	return true
}

func (s *runState) finish(index int, result Result) {
	if s.deadline.IsZero() {
		// 未设置整体超时时等待全部任务结束，每个任务只写自己的槽位。
		s.tasks[index].result = result
		return
	}
	s.Lock()
	if !s.closed {
		s.tasks[index].result = result
		s.tasks[index].finished = true
	}
	s.Unlock()
}

func (s *runState) skipRemaining(items []namedTask, from int, err error) {
	// 未派发的槽位只由调度方写入，快照在调度结束后才会读取。
	for i := from; i < len(items); i++ {
		s.tasks[i].result.Err = err
		if items[i].fn == nil {
			s.tasks[i].result.Err = ErrNilTask
		}
		s.tasks[i].finished = true
	}
}

func (s *runState) snapshot(items []namedTask) []Result {
	if s.deadline.IsZero() {
		results := make([]Result, len(s.tasks))
		for index, task := range s.tasks {
			results[index] = task.result
		}
		return results
	}
	s.Lock()
	defer s.Unlock()
	results := make([]Result, len(s.tasks))
	for index, task := range s.tasks {
		switch {
		case task.finished:
			results[index] = task.result
		case items[index].fn == nil:
			// 超时前未派发或尚未登记结果的 nil 任务也要保留 ErrNilTask。
			results[index].Err = ErrNilTask
		default:
			results[index] = Result{
				Err:      context.DeadlineExceeded,
				Started:  task.result.Started,
				TimedOut: true,
			}
		}
	}
	// 超时后尚未返回的任务不会修改快照，也不应让其值留在后台任务中。
	s.closed = true
	s.tasks = nil
	return results
}

func runTask(ctx context.Context, job taskJob, cancelOnError context.CancelFunc, state *runState) {
	var result Result
	switch {
	case job.item.fn == nil:
		result.Err = ErrNilTask
	case ctx.Err() != nil:
		result.Err = ctx.Err()
		// 父级先超时仍保留具名错误。整体到期则留给快照统一标记未完成任务。
		if result.Err == context.DeadlineExceeded && !state.deadline.IsZero() && !time.Now().Before(state.deadline) {
			return
		}
		// 已观察到取消的任务只登记结果，不再重复发送取消信号。
		cancelOnError = nil
	case !state.deadline.IsZero() && !state.start(job.index):
		// 截止时间可能先于 context 的超时通知到达。
		return
	default:
		result = callTask(ctx, job.item)
	}
	// 取消传播期间可能取得超时快照，先登记结果以保留触发取消的原始错误和返回值。
	state.finish(job.index, result)
	if result.Err != nil && cancelOnError != nil {
		cancelOnError()
	}
}

func runTasks(ctx context.Context, items []namedTask, limit int, deadline time.Time, cancelOnError context.CancelFunc) []Result {
	state := &runState{tasks: make([]taskState, len(items)), deadline: deadline}
	switch {
	case limit == 1:
		for index, item := range items {
			if err := ctx.Err(); err != nil {
				state.skipRemaining(items, index, err)
				break
			}
			runTask(ctx, taskJob{index: index, item: item}, cancelOnError, state)
		}
	case limit > 1 && limit < len(items):
		runLimitedTasks(ctx, items, limit, cancelOnError, state)
	default:
		runDirectTasks(ctx, items, cancelOnError, state)
	}
	return state.snapshot(items)
}

func runLimitedTasks(ctx context.Context, items []namedTask, limit int, cancelOnError context.CancelFunc, state *runState) {
	n := uint64(len(items))
	var next atomic.Uint64
	var wg sync.WaitGroup
	work := func() {
		defer wg.Done()
		for ctx.Err() == nil {
			i := next.Add(1) - 1
			if i >= n {
				return
			}
			runTask(ctx, taskJob{index: int(i), item: items[i]}, cancelOnError, state)
		}
	}
	for range limit {
		if ctx.Err() != nil || next.Load() >= n {
			break
		}
		wg.Add(1)
		go work()
	}
	wg.Wait()
	// 已领取的任务由各 worker 登记，取消后只补齐未领取的连续尾部。
	if i := next.Load(); i < n {
		state.skipRemaining(items, int(i), ctx.Err())
	}
}

func runDirectTasks(ctx context.Context, items []namedTask, cancelOnError context.CancelFunc, state *runState) {
	var wg sync.WaitGroup
	var done chan struct{}
	if state.deadline.IsZero() {
		wg.Add(len(items))
	} else {
		// 超时后不再接收通知，缓冲区须允许所有在途任务自行退出。
		done = make(chan struct{}, len(items))
	}
	// 同一次调用共享调度参数，每个 goroutine 只需接收自己的任务。
	run := func(job taskJob) {
		if done == nil {
			defer wg.Done()
		}
		runTask(ctx, job, cancelOnError, state)
		if done != nil {
			done <- struct{}{}
		}
	}
	for index, item := range items {
		err := ctx.Err()
		if done != nil && !time.Now().Before(state.deadline) {
			return
		}
		if err != nil {
			// 未派发的任务不会发出完成通知，两种等待方式都只计已派发项。
			state.skipRemaining(items, index, err)
			if done == nil {
				wg.Add(index - len(items))
			}
			items = items[:index]
			break
		}
		go run(taskJob{index: index, item: item})
	}
	if done == nil {
		wg.Wait()
		return
	}

	// 父 context 或失败取消只通知任务，不能提前结束整体等待。
	timer := time.NewTimer(time.Until(state.deadline))
	defer timer.Stop()
	for range items {
		select {
		case <-done:
		case <-timer.C:
			return
		}
	}
}

func collectSkipped(tasks map[string]Task, parentErr error, expired bool) (Report, error) {
	report := Report{Results: make(map[string]Result, len(tasks))}
	var taskErrors []error
	if !expired {
		taskErrors = make([]error, 0, len(tasks))
	}
	for name, fn := range tasks {
		if expired && fn != nil {
			report.Results[name] = Result{
				Err:      context.DeadlineExceeded,
				TimedOut: true,
			}
			continue
		}
		err := parentErr
		if fn == nil {
			err = ErrNilTask
		}
		report.Results[name] = Result{Err: err}
		taskErrors = append(taskErrors, &taskError{
			name: name,
			err:  err,
		})
	}
	// 只有有效任务超时才追加一次整体超时错误。
	if len(taskErrors) < len(tasks) {
		taskErrors = append(taskErrors, context.DeadlineExceeded)
	}
	return report, errors.Join(taskErrors...)
}

func collectResults(items []namedTask, results []Result) (Report, error) {
	report := Report{Results: make(map[string]Result, len(items))}
	var taskErrors []error
	timedOut := false
	for index, item := range items {
		result := results[index]
		report.Results[item.name] = result
		if result.TimedOut {
			timedOut = true
		} else if result.Err != nil {
			taskErrors = append(taskErrors, &taskError{
				name: item.name,
				err:  result.Err,
			})
		}
	}
	if timedOut {
		taskErrors = append(taskErrors, context.DeadlineExceeded)
	}
	return report, errors.Join(taskErrors...)
}

func callTask(ctx context.Context, item namedTask) (result Result) {
	result.Started = true
	start := time.Now()
	defer func() {
		recovered := recover()
		result.Duration = time.Since(start)
		if recovered != nil {
			result.Err = &PanicError{
				TaskName: item.name,
				Value:    recovered,
				Stack:    debug.Stack(),
			}
		}
	}()
	result.Value, result.Err = item.fn(ctx)
	return result
}
