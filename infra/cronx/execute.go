package cronx

import (
	"context"
	"errors"
	"fmt"
	"runtime/debug"
	"time"

	"github.com/bpcoder16/pixiu/logit"
)

func (s *Scheduler) execute(job Job) {
	// 即使已经获锁，关闭与函数进入之间仍有竞争，必须再次经过接纳门。
	if !s.admit() {
		return
	}
	defer s.work.Done()
	ctx := logit.NewRequestScope(s.ctx, logit.NewLogID())
	logit.AddField(ctx, logit.Str("job_name", job.Name))
	// 整轮耗时由调度器独立记录，避免长任务持有每次下游调用的耗时明细。
	ctx = logit.WithoutDuration(ctx)
	var cancel context.CancelFunc
	if job.Timeout > 0 {
		ctx, cancel = context.WithTimeout(ctx, job.Timeout)
	} else {
		ctx, cancel = context.WithCancel(ctx)
	}
	defer cancel()
	started := time.Now()
	var stopWarning func() bool
	var warningDone chan struct{}
	if job.Timeout > 0 {
		warningDone = make(chan struct{})
		stopWarning = context.AfterFunc(ctx, func() {
			if errors.Is(ctx.Err(), context.DeadlineExceeded) {
				logit.Warn(ctx, "CronJobTimeout", logit.Dur("duration", time.Since(started)))
			}
			close(warningDone)
		})
	}
	err, panicked, stack := invoke(ctx, job.Handler)
	ended := time.Now()
	// 先停止尚未触发的告警，再读取取消状态，避免同一轮已告警却记为成功。
	stopped := stopWarning == nil || stopWarning()
	ctxErr := ctx.Err()
	// 定时器可能还未获调度；只补判尚未观察到取消的任务。
	if deadline, ok := ctx.Deadline(); ok && ctxErr == nil && !ended.Before(deadline) {
		ctxErr = context.DeadlineExceeded
	}
	if !stopped {
		// 等已触发的回调写完再记录结果，等待时间不计入业务耗时。
		<-warningDone
	} else if errors.Is(ctxErr, context.DeadlineExceeded) {
		logit.Warn(ctx, "CronJobTimeout", logit.Dur("duration", ended.Sub(started)))
	}
	status, level := "success", job.SuccessLevel
	switch {
	case panicked:
		status, level = "panic", logit.ErrorLevel
	case errors.Is(ctxErr, context.DeadlineExceeded):
		status, level = "timeout", logit.WarnLevel
		if err == nil {
			err = ctxErr
		} else if !matchesCancellation(err, ctxErr) {
			err = errors.Join(err, ctxErr)
		}
	case ctxErr != nil && (err == nil || matchesCancellation(err, ctxErr)):
		status, level = "canceled", logit.DebugLevel
		if err == nil {
			err = ctxErr
		}
	case err != nil:
		status, level = "error", logit.ErrorLevel
	}
	fields := []logit.Field{logit.Str("status", status), logit.Dur("duration", ended.Sub(started))}
	if err != nil {
		// 回调的 Error 方法可能 panic，交给 fmt 生成诊断文本。
		fields = append(fields, logit.Str("err", fmt.Sprint(err)))
	}
	if stack != "" {
		fields = append(fields, logit.Str("stack", stack))
	}
	logit.Output(ctx, level, 0, "CronJobResult", fields...)
}

func matchesCancellation(err, ctxErr error) (matched bool) {
	// 业务错误的 Is 或 Unwrap 可能 panic，无法确认取消时按业务失败记录。
	defer func() {
		if recover() != nil {
			matched = false
		}
	}()
	return errors.Is(err, ctxErr)
}

func invoke(ctx context.Context, handler Handler) (err error, panicked bool, stack string) {
	defer func() {
		if value := recover(); value != nil {
			err, panicked, stack = fmt.Errorf("panic: %v", value), true, string(debug.Stack())
		}
	}()
	err = handler(ctx)
	return
}
