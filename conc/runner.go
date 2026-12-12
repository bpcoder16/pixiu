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
	result Result
	// 取消后跳过的任务也可登记结果；未登记的结果由 collectResults 补齐。
	resultRecorded bool
}

type runState struct {
	sync.Mutex
	tasks    []taskState
	deadline time.Time
}

func (s *runState) start(index int) bool {
	s.Lock()
	defer s.Unlock()
	if s.tasks == nil || !time.Now().Before(s.deadline) {
		return false
	}
	s.tasks[index].result.Started = true
	return true
}

func (s *runState) finish(index int, result Result) {
	if s.deadline.IsZero() {
		// 未设置整体超时时等待全部任务结束，每个任务只写自己的槽位。
		s.tasks[index].result = result
		s.tasks[index].resultRecorded = true
		return
	}
	s.Lock()
	if s.tasks != nil {
		s.tasks[index].result = result
		s.tasks[index].resultRecorded = true
	}
	s.Unlock()
}

func (s *runState) snapshot() []taskState {
	if s.deadline.IsZero() {
		return s.tasks
	}
	// 锁内移交结果切片，迟到的任务不再写入，也不持有已完成的结果。
	s.Lock()
	tasks := s.tasks
	s.tasks = nil
	s.Unlock()
	return tasks
}

func runTask(ctx context.Context, job taskJob, cancelOnError context.CancelFunc, state *runState) {
	var result Result
	ctxErr := ctx.Err()
	switch {
	case job.item.fn == nil:
		result.Err = ErrNilTask
	case ctxErr != nil:
		// 取消后保留任务名，但不调用尚未开始的函数。
		result.Err = ctxErr
		if result.Err == context.DeadlineExceeded && !state.deadline.IsZero() {
			// 父级更早超时仍属于取消跳过，整体超时则留给快照统一标记。
			if deadline, ok := ctx.Deadline(); ok && deadline.Equal(state.deadline) {
				return
			}
		}
	case !state.deadline.IsZero() && !state.start(job.index):
		return
	default:
		result = callTask(ctx, job.item)
	}
	// 取消传播可能跨过截止时间，先保存结果，避免快照将失败任务误记为超时。
	state.finish(job.index, result)
	// 开始前已观察到取消时，保留逐项错误，无需再次传播取消。
	if result.Err != nil && cancelOnError != nil && ctxErr == nil {
		// 截止后由派生 context 通知超时，避免迟到的失败将其改为主动取消。
		if !state.deadline.IsZero() && !time.Now().Before(state.deadline) {
			return
		}
		cancelOnError()
	}
}

// skipTasks 只写入尚未派发的连续区间，保留 nil 任务自身的错误。
func skipTasks(items []namedTask, tasks []taskState, err error) {
	for i, item := range items {
		tasks[i].resultRecorded = true
		tasks[i].result.Err = err
		if item.fn == nil {
			tasks[i].result.Err = ErrNilTask
		}
	}
}

func runTasks(ctx context.Context, items []namedTask, limit int, deadline time.Time, cancelOnError context.CancelFunc) []taskState {
	tasks := make([]taskState, len(items))
	if err := ctx.Err(); err != nil {
		// 整体时限也已耗尽时，留给 collectResults 统一处理。
		if !deadline.IsZero() && !time.Now().Before(deadline) {
			return tasks
		}
		skipTasks(items, tasks, err)
		return tasks
	}
	state := &runState{
		tasks:    tasks,
		deadline: deadline,
	}
	if limit > 0 && limit < len(items) {
		runLimitedTasks(ctx, items, limit, cancelOnError, state)
	} else {
		runDirectTasks(ctx, items, cancelOnError, state)
	}
	return state.snapshot()
}

func runLimitedTasks(ctx context.Context, items []namedTask, limit int, cancelOnError context.CancelFunc, state *runState) {
	var next atomic.Uint64
	work := func() {
		for ctx.Err() == nil {
			i := next.Add(1) - 1
			if i >= uint64(len(items)) {
				return
			}
			runTask(ctx, taskJob{index: int(i), item: items[i]}, cancelOnError, state)
		}
	}
	var wg sync.WaitGroup
	for range limit {
		// 轻量任务可能已被先启动的 worker 全部领取。
		if next.Load() >= uint64(len(items)) || ctx.Err() != nil {
			break
		}
		wg.Go(work)
	}
	wg.Wait()
	// worker 退出后领取边界已固定，剩余结果由调用方一次补齐。
	if i := next.Load(); i < uint64(len(items)) {
		skipTasks(items[i:], state.tasks[i:], ctx.Err())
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
	dispatched := 0
	for index, item := range items {
		err := ctx.Err()
		if done != nil && !time.Now().Before(state.deadline) {
			break
		}
		if err != nil {
			skipTasks(items[index:], state.tasks[index:], err)
			break
		}
		go run(taskJob{index: index, item: item})
		dispatched++
	}
	if done == nil {
		// 预先登记了整批任务，取消后扣除没有对应 goroutine 的部分。
		if dispatched < len(items) {
			wg.Add(dispatched - len(items))
		}
		wg.Wait()
		return
	}

	// 先等派生 context 发出超时通知，避免独立计时器先到，返回时把超时改成主动取消。
	canceled := ctx.Done()
	var timeout <-chan time.Time
	for dispatched > 0 {
		select {
		case <-done:
			dispatched--
		case <-canceled:
			remaining := time.Until(state.deadline)
			if remaining <= 0 {
				return
			}
			// 父级或失败提前取消，仍按剩余时限等待在途任务。
			canceled = nil
			timer := time.NewTimer(remaining)
			defer timer.Stop()
			timeout = timer.C
		case <-timeout:
			return
		}
	}
}

func collectResults(items []namedTask, results []taskState) (Report, error) {
	report := Report{Results: make(map[string]Result, len(items))}
	var taskErrors []error
	timedOut := false
	for index, item := range items {
		result := results[index].result
		if !results[index].resultRecorded {
			if item.fn == nil {
				result.Err = ErrNilTask
			} else {
				result.Err = context.DeadlineExceeded
				result.TimedOut = true
			}
		}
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
