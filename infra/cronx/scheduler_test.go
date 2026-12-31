package cronx

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bpcoder16/pixiu/logit"
	"github.com/go-co-op/gocron/v2"
)

func waitFor(t *testing.T, ready func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for !ready() {
		if time.Now().After(deadline) {
			t.Fatal("等待状态超时")
		}
		time.Sleep(time.Millisecond)
	}
}

func runScheduler(t *testing.T, cfg Config, jobs ...Job) (*Scheduler, <-chan error) {
	t.Helper()
	s, err := New(cfg, jobs...)
	if err != nil {
		t.Fatal(err)
	}
	result := make(chan error, 1)
	go func() { result <- s.Run() }()
	t.Cleanup(func() {
		_ = stopAndWait(s.Stop, s.Wait, s.Cancel)
	})
	return s, result
}

func TestConfiguration(t *testing.T) {
	job := Job{
		Name:    "job",
		Every:   time.Second,
		Handler: func(context.Context) error { return nil },
	}
	for _, tc := range []struct {
		name string
		edit func(*Config, *Job)
	}{
		{"name", func(_ *Config, j *Job) { j.Name = " job" }},
		{"handler", func(_ *Config, j *Job) { j.Handler = nil }},
		{"missing-schedule", func(_ *Config, j *Job) { j.Every = 0 }},
		{"negative-every", func(_ *Config, j *Job) { j.Every = -1 }},
		{"multiple", func(_ *Config, j *Job) { j.Cron = "* * * * * *" }},
		{"five-fields", func(_ *Config, j *Job) {
			j.Every = 0
			j.Cron = "* * * * *"
		}},
		{"timezone", func(_ *Config, j *Job) {
			j.Every = 0
			j.Cron = "TZ=UTC * * * * *"
		}},
		{"impossible", func(_ *Config, j *Job) {
			j.Every = 0
			j.Cron = "0 0 0 31 2 *"
		}},
		{"random-range", func(_ *Config, j *Job) {
			j.Every = 0
			j.RandomEvery = &RandomInterval{
				Min: time.Second,
				Max: time.Second,
			}
		}},
		{"timeout", func(_ *Config, j *Job) { j.Timeout = -1 }},
		{"level", func(_ *Config, j *Job) { j.SuccessLevel = logit.WarnLevel }},
		{"locked-timeout", func(c *Config, _ *Job) {
			c.Locker = lockerFunc(func(context.Context, string) (gocron.Lock, error) { return nil, errors.New("unused") })
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, j := Config{}, job
			tc.edit(&cfg, &j)
			if s, err := New(cfg, j); err == nil {
				_ = stopAndWait(s.Stop, s.Wait, s.Cancel)
				t.Fatal("应拒绝无效配置")
			}
		})
	}
	if s, err := New(Config{}, job, job); err == nil {
		_ = stopAndWait(s.Stop, s.Wait, s.Cancel)
		t.Fatal("应拒绝重复任务")
	}
}

func TestNewRegistrationFailure(t *testing.T) {
	// 先成功登记一个任务，后续登记失败时由 synctest 检查引擎 goroutine 是否退出。
	synctest.Test(t, func(t *testing.T) {
		records := recordLogs(t)
		handler := func(context.Context) error { return nil }
		s, err := New(Config{}, Job{
			Name:    "valid",
			Every:   time.Second,
			Handler: handler,
		}, Job{
			Name:    "impossible",
			Cron:    "0 0 0 31 2 *",
			Handler: handler,
		})
		if s != nil || !errors.Is(err, gocron.ErrCronJobInvalid) {
			t.Fatalf("构造失败应返回空实例并保留注册错误: schedulerNil=%v err=%v", s == nil, err)
		}
		for _, record := range records() {
			if strings.Contains(record, "CronStopped") {
				t.Fatalf("注册失败不应输出停机日志: %s", record)
			}
		}
	})
}

func TestMinimumInterval(t *testing.T) {
	for _, schedule := range []string{"every", "randomEvery"} {
		for _, interval := range []time.Duration{time.Nanosecond, 100*time.Millisecond - time.Nanosecond, 100 * time.Millisecond} {
			t.Run(schedule+"/"+interval.String(), func(t *testing.T) {
				job := Job{
					Name:    "job",
					Handler: func(context.Context) error { return nil },
				}
				if schedule == "every" {
					job.Every = interval
				} else {
					job.RandomEvery = &RandomInterval{
						Min: interval,
						Max: interval + time.Nanosecond,
					}
				}
				s, err := New(Config{}, job)
				if s != nil {
					t.Cleanup(func() {
						if err := stopAndWait(s.Stop, s.Wait, s.Cancel); err != nil {
							t.Error(err)
						}
					})
				}
				if interval < 100*time.Millisecond {
					if err == nil || !strings.Contains(err.Error(), "100ms") || s != nil {
						t.Fatalf("小于 100ms 应在构造时拒绝并说明下限: schedulerNil=%v err=%v", s == nil, err)
					}
				} else if err != nil {
					t.Fatalf("恰好 100ms 应允许构造: %v", err)
				}
			})
		}
	}
}

func TestCronLocation(t *testing.T) {
	for _, tc := range []struct {
		name         string
		location     *time.Location
		wantUTCClock string
	}{
		{
			name:         "default-shanghai",
			wantUTCClock: "01:00:00",
		},
		{
			name:         "explicit-utc",
			location:     time.UTC,
			wantUTCClock: "09:00:00",
		},
		{
			name:         "unnamed-fixed-zone",
			location:     time.FixedZone("", 8*60*60),
			wantUTCClock: "01:00:00",
		},
		{
			name:         "custom-zone-name",
			location:     time.FixedZone("business-zone", 5*60*60+45*60),
			wantUTCClock: "03:15:00",
		},
		{
			name:         "name-must-not-override-offset",
			location:     time.FixedZone("UTC", -5*60*60),
			wantUTCClock: "14:00:00",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, _ := runScheduler(t, Config{Location: tc.location}, Job{
				Name:    "daily-report",
				Cron:    "0 0 9 * * *",
				Handler: func(context.Context) error { return nil },
			})
			var next time.Time
			waitFor(t, func() bool {
				var err error
				next, err = s.engine.Jobs()[0].NextRun()
				if err != nil {
					t.Fatal(err)
				}
				return !next.IsZero()
			})
			if got := next.UTC().Format("15:04:05"); got != tc.wantUTCClock {
				t.Fatalf("每天 9 点任务的下次执行 UTC 时间 = %s，期望 %s", got, tc.wantUTCClock)
			}
		})
	}
}

func TestSchedulesAndContextIsolation(t *testing.T) {
	seen := make(chan string, 128)
	var completed [3]atomic.Int32
	handler := func(index int) Handler {
		return func(ctx context.Context) error {
			id, ok := logit.LogIDFromContext(ctx)
			if !ok {
				return errors.New("missing logId")
			}
			logit.AddField(ctx, logit.Str("round", id))
			seen <- id
			completed[index].Add(1)
			return nil
		}
	}
	s, result := runScheduler(t, Config{},
		Job{
			Name:    "fixed",
			Every:   100 * time.Millisecond,
			Handler: handler(0),
		},
		Job{
			Name: "random",
			RandomEvery: &RandomInterval{
				Min: 100 * time.Millisecond,
				Max: 150 * time.Millisecond,
			},
			Handler: handler(1),
		},
		Job{
			Name:    "cron",
			Cron:    "* * * * * *",
			Handler: handler(2),
		},
	)
	waitFor(t, func() bool {
		for i := range completed {
			if completed[i].Load() == 0 {
				return false
			}
		}
		return true
	})
	if err := stopAndWait(s.Stop, s.Wait, s.Cancel); err != nil {
		t.Fatal(err)
	}
	if err := <-result; err != nil {
		t.Fatal(err)
	}
	ids := map[string]bool{}
	close(seen)
	for id := range seen {
		if ids[id] {
			t.Fatal("每轮应生成独立 logId")
		}
		ids[id] = true
	}
}

func TestDrainAllowsCompletionAndUnlock(t *testing.T) {
	entered, finish, unlocking, unlock := make(chan struct{}), make(chan struct{}), make(chan struct{}), make(chan struct{})
	finishTask := sync.OnceFunc(func() { close(finish) })
	finishUnlock := sync.OnceFunc(func() { close(unlock) })
	defer finishTask()
	defer finishUnlock()
	var canceled atomic.Bool
	locker := lockerFunc(func(_ context.Context, name string) (gocron.Lock, error) {
		if name != "job" {
			return nil, errors.New("unstable name")
		}
		return lockFunc(func(ctx context.Context) error {
			if ctx.Err() != nil {
				canceled.Store(true)
			}
			close(unlocking)
			<-unlock
			return nil
		}), nil
	})
	s, result := runScheduler(t, Config{
		Locker: locker,
	}, Job{
		Name:    "job",
		Every:   100 * time.Millisecond,
		Timeout: time.Second,
		Handler: func(ctx context.Context) error {
			close(entered)
			<-finish
			if ctx.Err() != nil {
				canceled.Store(true)
			}
			return nil
		},
	})
	<-entered
	if err := s.Stop(); err != nil {
		t.Fatal(err)
	}
	finishTask()
	<-unlocking
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := s.Wait(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("解锁尚未完成时 Wait = %v, 期望 context.Canceled", err)
	}
	finishUnlock()
	waitCtx, cancelWait := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancelWait()
	if err := s.Wait(waitCtx); err != nil {
		t.Fatal(err)
	}
	if err := <-result; err != nil {
		t.Fatal(err)
	}
	if canceled.Load() {
		t.Fatal("排空任务与解锁 context 不应被引擎取消")
	}
	// 任务和解锁都已完成，迟到的 Cancel 不应改变排空结果。
	s.Cancel()
	if err := s.Wait(ctx); err != nil {
		t.Fatalf("正常排空后 Cancel 改变了 Wait 结果: %v", err)
	}
}

func TestLateLockDuringShutdownNeverRuns(t *testing.T) {
	acquiring, release := make(chan struct{}), make(chan struct{})
	finish := sync.OnceFunc(func() { close(release) })
	defer finish()
	var runs, unlocks atomic.Int32
	lockCtxCh := make(chan context.Context, 1)
	locker := lockerFunc(func(ctx context.Context, _ string) (gocron.Lock, error) {
		lockCtxCh <- ctx
		close(acquiring)
		<-release
		return lockFunc(func(ctx context.Context) error {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			unlocks.Add(1)
			return nil
		}), nil
	})
	s, _ := runScheduler(t, Config{Locker: locker}, Job{
		Name:    "job",
		Every:   100 * time.Millisecond,
		Timeout: time.Second,
		Handler: func(context.Context) error {
			runs.Add(1)
			return nil
		},
	})
	<-acquiring
	lockCtx := <-lockCtxCh
	result := make(chan error, 1)
	go func() { result <- stopAndWait(s.Stop, s.Wait, s.Cancel) }()
	waitFor(t, s.closing.Load)
	finish()
	if err := <-result; err != nil {
		t.Fatal(err)
	}
	if runs.Load() != 0 {
		t.Fatal("关闭后获锁不得进入 Handler")
	}
	if unlocks.Load() != 1 {
		t.Fatalf("迟到获锁应解锁一次，实际次数: %d", unlocks.Load())
	}
	if !errors.Is(lockCtx.Err(), context.Canceled) {
		t.Fatalf("迟到获锁解锁结束后持锁 context 应已释放: %v", lockCtx.Err())
	}
}

func TestLockContextLifecycleDuringDrainAndCancel(t *testing.T) {
	holderEntered := make(chan context.Context, 1)
	holderFinish := make(chan struct{})
	holderUnlocking := make(chan struct{})
	holderUnlock := make(chan struct{})
	acquiring := make(chan struct{})
	acquireCanceled := make(chan struct{})
	finishTask := sync.OnceFunc(func() { close(holderFinish) })
	finishUnlock := sync.OnceFunc(func() { close(holderUnlock) })
	defer finishTask()
	defer finishUnlock()

	holderLockCtxCh := make(chan context.Context, 1)
	acquireLockCtxCh := make(chan context.Context, 1)
	var holderUnlocks, acquireRuns atomic.Int32

	locker := lockerFunc(func(ctx context.Context, name string) (gocron.Lock, error) {
		switch name {
		case "holder":
			holderLockCtxCh <- ctx
			return lockFunc(func(unlockCtx context.Context) error {
				deadline, ok := unlockCtx.Deadline()
				if unlockCtx.Err() != nil || !ok || time.Until(deadline) > time.Second {
					t.Errorf("解锁应使用独立未取消的 1s context: err=%v ok=%v", unlockCtx.Err(), ok)
				}
				if ctx.Err() != nil {
					t.Errorf("解锁完成前持锁 context 不应提前取消: %v", ctx.Err())
				}
				holderUnlocks.Add(1)
				close(holderUnlocking)
				<-holderUnlock
				return nil
			}), nil
		case "acquirer":
			acquireLockCtxCh <- ctx
			close(acquiring)
			<-ctx.Done()
			close(acquireCanceled)
			return nil, ctx.Err()
		default:
			return nil, errors.New("unexpected job")
		}
	})

	s, ran := runScheduler(t, Config{Locker: locker},
		Job{
			Name:    "holder",
			Every:   100 * time.Millisecond,
			Timeout: 5 * time.Second,
			Handler: func(ctx context.Context) error {
				holderEntered <- ctx
				<-holderFinish
				return ctx.Err()
			},
		},
		Job{
			Name:    "acquirer",
			Every:   100 * time.Millisecond,
			Timeout: 5 * time.Second,
			Handler: func(context.Context) error {
				acquireRuns.Add(1)
				return nil
			},
		},
	)

	var taskCtx context.Context
	select {
	case taskCtx = <-holderEntered:
	case <-time.After(3 * time.Second):
		t.Fatal("持锁任务未进入 Handler")
	}
	holderLockCtx := <-holderLockCtxCh
	select {
	case <-acquiring:
	case <-time.After(3 * time.Second):
		t.Fatal("竞争任务未进入 Lock")
	}
	acquireLockCtx := <-acquireLockCtxCh

	if err := s.Stop(); err != nil {
		t.Fatal(err)
	}
	// acquirer 收到取消信号，证明引擎已取消各任务的获锁 context。
	select {
	case <-acquireCanceled:
	case <-time.After(3 * time.Second):
		t.Fatal("停机期间获取锁未收到引擎取消信号")
	}
	if !errors.Is(acquireLockCtx.Err(), context.Canceled) {
		t.Fatalf("获锁失败后 context 应已取消: %v", acquireLockCtx.Err())
	}
	if holderLockCtx.Err() != nil {
		t.Fatalf("已获锁任务在 Stop 排空期间持锁 context 不应被取消: %v", holderLockCtx.Err())
	}
	if taskCtx.Err() != nil {
		t.Fatalf("Stop 排空期间业务 context 不应被取消: %v", taskCtx.Err())
	}
	if holderUnlocks.Load() != 0 {
		t.Fatal("Handler 未返回前不得解锁")
	}

	s.Cancel()
	select {
	case <-taskCtx.Done():
	case <-time.After(time.Second):
		t.Fatal("Cancel 后业务未收到取消信号")
	}
	if holderLockCtx.Err() != nil {
		t.Fatalf("Cancel 后在 Handler 实际返回前持锁 context 仍应保持有效: %v", holderLockCtx.Err())
	}
	if holderUnlocks.Load() != 0 {
		t.Fatal("Cancel 后在 Handler 实际返回前不得提前解锁")
	}

	finishTask()
	select {
	case <-holderUnlocking:
	case <-time.After(3 * time.Second):
		t.Fatal("Handler 返回后未触发 Unlock")
	}
	finishUnlock()

	waitCtx, cancelWait := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancelWait()
	if err := s.Wait(waitCtx); err != nil {
		t.Fatal(err)
	}
	if err := <-ran; err != nil {
		t.Fatal(err)
	}
	if !errors.Is(holderLockCtx.Err(), context.Canceled) {
		t.Fatalf("Unlock 完成后持锁 context 应已释放: %v", holderLockCtx.Err())
	}
	if acquireRuns.Load() != 0 {
		t.Fatal("获锁被取消的任务不得进入 Handler")
	}
}

func TestLockAcquireFailureReleasesContext(t *testing.T) {
	failed := make(chan context.Context, 1)
	once := sync.Once{}
	locker := lockerFunc(func(ctx context.Context, _ string) (gocron.Lock, error) {
		once.Do(func() { failed <- ctx })
		return nil, errors.New("lock busy")
	})
	s, _ := runScheduler(t, Config{Locker: locker}, Job{
		Name:    "job",
		Every:   100 * time.Millisecond,
		Timeout: time.Second,
		Handler: func(context.Context) error { return nil },
	})
	var lockCtx context.Context
	select {
	case lockCtx = <-failed:
	case <-time.After(3 * time.Second):
		t.Fatal("任务未尝试获取锁")
	}
	// 不停机，确认获锁失败本身就会立即释放派生的持锁 context。
	select {
	case <-lockCtx.Done():
	case <-time.After(time.Second):
		t.Fatal("获锁失败后未释放派生 context")
	}
	if err := stopAndWait(s.Stop, s.Wait, s.Cancel); err != nil {
		t.Fatal(err)
	}
}

func TestErrorsPanicAndTimeoutKeepSchedulerRunning(t *testing.T) {
	records := recordLogs(t)
	var n atomic.Int32
	release := make(chan struct{})
	finish := sync.OnceFunc(func() { close(release) })
	defer finish()
	s, _ := runScheduler(t, Config{}, Job{
		Name:    "job",
		Every:   100 * time.Millisecond,
		Timeout: 30 * time.Millisecond,
		Handler: func(context.Context) error {
			switch n.Add(1) {
			case 1:
				return errors.New("business failure")
			case 2:
				panic("business panic")
			case 3:
				<-release
			}
			return nil
		},
	})
	waitFor(t, func() bool { return n.Load() == 3 })
	// 跨过至少两个 100ms 调度周期，确认超时后仍未返回的任务不会重入。
	time.Sleep(250 * time.Millisecond)
	if n.Load() != 3 {
		t.Fatalf("超时但尚未返回的任务仍应阻止重入，实际次数: %d", n.Load())
	}
	finish()
	waitFor(t, func() bool { return countResults(records(), "success") > 0 })
	if err := stopAndWait(s.Stop, s.Wait, s.Cancel); err != nil {
		t.Fatal(err)
	}
	for _, status := range []string{"error", "panic", "timeout"} {
		if count := countResults(records(), status); count != 1 {
			t.Fatalf("%s 结果应只出现一次，实际次数: %d", status, count)
		}
	}
	found := false
	for _, record := range records() {
		if strings.Contains(record, "CronJobResult") && strings.Contains(record, "business failure") {
			found = true
		}
	}
	if !found {
		t.Fatal("业务失败日志应保留错误原因")
	}
}

func TestConcurrentCloseBeforeRun(t *testing.T) {
	s, err := New(Config{})
	if err != nil {
		t.Fatal(err)
	}
	engine := &blockedStartEngine{Scheduler: s.engine}
	s.engine = engine
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			if err := stopAndWait(s.Stop, s.Wait, s.Cancel); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if err := s.Run(); !errors.Is(err, ErrClosed) {
		t.Fatalf("关闭后应拒绝启动: %v", err)
	}
	// 即使已正常排空，停机日志超时仍可能触发首次 Cancel。
	s.Cancel()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := s.Wait(ctx); err != nil || engine.shutdowns.Load() != 1 {
		t.Fatalf("排空后 Cancel 改变了关闭结果: Wait=%v, 引擎关闭 %d 次", err, engine.shutdowns.Load())
	}
}

func TestRunShutdownRace(t *testing.T) {
	for range 25 {
		s, err := New(Config{})
		if err != nil {
			t.Fatal(err)
		}
		start := make(chan struct{})
		ran, closed := make(chan error, 1), make(chan error, 1)
		go func() {
			<-start
			ran <- s.Run()
		}()
		go func() {
			<-start
			closed <- stopAndWait(s.Stop, s.Wait, s.Cancel)
		}()
		close(start)
		select {
		case err := <-closed:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("启动与关闭竞争造成关闭阻塞")
		}
		select {
		case err := <-ran:
			if err != nil && !errors.Is(err, ErrClosed) {
				t.Fatal(err)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("关闭后 Run 未返回")
		}
	}
}

type lockerFunc func(context.Context, string) (gocron.Lock, error)

func (f lockerFunc) Lock(ctx context.Context, name string) (gocron.Lock, error) { return f(ctx, name) }

type lockFunc func(context.Context) error

func (f lockFunc) Unlock(ctx context.Context) error { return f(ctx) }

// Wait 读取 Done 时已通过排空检查，此时再发出取消通知。
type waitContext struct {
	context.Context
	onWait func()
}

func (ctx waitContext) Done() <-chan struct{} {
	ctx.onWait()
	return ctx.Context.Done()
}

func TestExplicitCancelAfterWaitDeadline(t *testing.T) {
	entered := make(chan context.Context, 1)
	release := make(chan struct{})
	finish := sync.OnceFunc(func() { close(release) })
	defer finish()
	s, ran := runScheduler(t, Config{}, Job{
		Name:  "blocked",
		Every: 100 * time.Millisecond,
		Handler: func(ctx context.Context) error {
			entered <- ctx
			<-release
			return nil
		},
	})
	var taskCtx context.Context
	select {
	case taskCtx = <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("任务未启动")
	}
	if err := s.Stop(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-ran:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("停收后 Run 未返回")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	if err := s.Wait(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("未按期限返回: %v", err)
	}
	if taskCtx.Err() != nil {
		t.Fatal("停收或等待提前取消了任务")
	}
	waiting := make(chan struct{})
	waited := make(chan error, 1)
	go func() {
		waited <- s.Wait(waitContext{
			Context: t.Context(),
			onWait:  sync.OnceFunc(func() { close(waiting) }),
		})
	}()
	select {
	case <-waiting:
	case <-time.After(time.Second):
		t.Fatal("Wait 未进入等待")
	}
	canceled := make(chan struct{})
	go func() {
		s.Cancel()
		close(canceled)
	}()
	select {
	case <-canceled:
	case <-time.After(time.Second):
		t.Fatal("Cancel 等待了任务或 Wait 返回")
	}
	if taskCtx.Err() != context.Canceled {
		t.Fatal("Cancel 返回时仍未取消任务")
	}
	if err := s.Wait(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("任务未返回时不应确认排空: %v", err)
	}
	select {
	case err := <-waited:
		t.Fatalf("任务未返回时 Wait 提前结束: %v", err)
	default:
	}
	finish()
	select {
	case err := <-waited:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("任务返回后 Wait 未完成")
	}
}

func TestWaitDeadlineIncludesUnlock(t *testing.T) {
	unlocking, release := make(chan struct{}), make(chan struct{})
	finish := sync.OnceFunc(func() { close(release) })
	defer finish()
	locker := lockerFunc(func(context.Context, string) (gocron.Lock, error) {
		return lockFunc(func(context.Context) error {
			close(unlocking)
			<-release
			return nil
		}), nil
	})
	s, _ := runScheduler(t, Config{Locker: locker}, Job{
		Name:    "job",
		Every:   100 * time.Millisecond,
		Timeout: time.Second,
		Handler: func(context.Context) error { return nil },
	})
	<-unlocking
	if err := s.Stop(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	if err := s.Wait(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("解锁未结束，不应假报排空: %v", err)
	}
	s.Cancel()
	finish()
	if err := s.Wait(context.Background()); err != nil {
		t.Fatal(err)
	}
}
