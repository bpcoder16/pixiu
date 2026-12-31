package cronx

import (
	"context"
	"time"

	"github.com/bpcoder16/pixiu/logit"
	"github.com/go-co-op/gocron/v2"
)

type trackedLocker struct {
	s      *Scheduler
	locker gocron.Locker
}

func (l *trackedLocker) Lock(ctx context.Context, name string) (gocron.Lock, error) {
	if !l.s.admit() {
		return nil, ErrClosed
	}
	// 获取锁期间跟随引擎停机取消；获锁成功后解除关联，避免排空期间中断持锁续租。
	holdCtx, cancelHold := context.WithCancel(context.WithoutCancel(ctx))
	stopAcquireCancel := context.AfterFunc(ctx, cancelHold)
	lock, err := l.locker.Lock(holdCtx, name)
	if err != nil {
		stopAcquireCancel()
		cancelHold()
		defer l.s.work.Done()
		logit.Warn(l.s.ctx, "CronJobSkipped", logit.Str("job_name", name), logit.Str("reason", "lock_not_acquired"), logit.Err(err))
		return nil, err
	}
	stopAcquireCancel()
	// 成功获取的计数与持锁 context 生命周期转移给锁对象，待 Unlock 结束时释放。
	return &trackedLock{
		s:      l.s,
		lock:   lock,
		name:   name,
		cancel: cancelHold,
	}, nil
}

type trackedLock struct {
	s      *Scheduler
	lock   gocron.Lock
	name   string
	cancel context.CancelFunc
}

func (l *trackedLock) Unlock(ctx context.Context) error {
	defer l.s.work.Done()
	// 解锁使用独立短期限，避免受引擎停机取消影响。
	releaseCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
	defer cancel()
	started := time.Now()
	err := l.lock.Unlock(releaseCtx)
	// 先通知续租结束，避免慢日志延长持锁时间。
	l.cancel()
	if err != nil {
		logit.Error(l.s.ctx, "CronUnlockFailed", logit.Str("job_name", l.name), logit.Dur("duration", time.Since(started)), logit.Err(err))
	}
	return err
}
