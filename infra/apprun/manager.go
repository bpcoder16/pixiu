package apprun

import (
	"context"
	"errors"
	"fmt"
	"runtime/debug"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bpcoder16/pixiu/logit"
)

var (
	ErrStarted          = errors.New("apprun: manager already started")
	ErrNilContext       = errors.New("apprun: nil context")
	ErrNoServices       = errors.New("apprun: no services registered")
	ErrInvalidService   = errors.New("apprun: invalid service")
	ErrDuplicateService = errors.New("apprun: duplicate service name")
	ErrUnexpectedExit   = errors.New("apprun: service exited before shutdown")
	// ErrShutdownTimeout 表示统一停收与排空期限耗尽；尚未结束的回调可能继续执行。
	ErrShutdownTimeout = errors.New("apprun: shutdown timeout")
)

const defaultShutdownTimeout = 30 * time.Second

// Service 描述常驻服务，全部回调必填。Stop 只封闭入口并启动排空，Wait 等待实际工作结束。
// Stop 结束时若已超时则跳过 Wait。Wait 返回 nil 才确认排空，错误或 panic 会立即触发该服务的 Cancel。
// Cancel 只发出协作取消通知，必须立即返回；超时不保证任意 Go 任务已经终止。
// 关闭期限到达时，Cancel 可能先于 Stop 调用，也可能与 Stop 或 Wait 并发执行。
// 即使 Wait 已返回 nil，若 Run 或停机日志尚未完成，管理器仍可能在超时时调用 Cancel。
// 服务须保证上述情况下调用 Cancel 都是安全的。
// Cancel 不得等待 Stop、Wait 或 Run 完成，也不得依赖 Stop 初始化取消所需的状态。
// 若 Cancel 也调用 Stop，须保证重复或并发调用 Stop 时只启动一次排空。
// Stop/Cancel 可先于或并发于 Run，停收后 Run 不得重新启动。Run 不得只启动后台任务就返回。
// 回调返回的错误（含包装链）和 panic 值须支持并发格式化，超时后停机日志和宿主可能同时读取它们。
type Service struct {
	Name   string
	Run    func() error
	Stop   func() error
	Wait   func(context.Context) error
	Cancel func()
}

// Manager 并发运行常驻服务，统一停收并并行排空。零值可用，使用后不可复制。
// 单个 Manager 只能启动一次，停机返回后不可复用（再次 Run 返回 ErrStarted）。
// 自定义关闭期限须通过 New 设置，创建后不可修改。
// 登记顺序不代表启动依赖或停机顺序；登记成功的服务由本次 Run 负责停收。
type Manager struct {
	// shutdownTimeout 是全部服务共享的关闭期限，不包含 Run 返回后的资源清理时间。
	shutdownTimeout time.Duration

	mu       sync.Mutex
	services []Service
	started  bool
}

// New 创建管理器并固定总关闭期限；零值默认 30 秒，负值返回错误。
func New(shutdownTimeout time.Duration) (*Manager, error) {
	if shutdownTimeout < 0 {
		return nil, fmt.Errorf("apprun: negative shutdown timeout: %s", shutdownTimeout)
	}
	if shutdownTimeout == 0 {
		shutdownTimeout = defaultShutdownTimeout
	}
	return &Manager{shutdownTimeout: shutdownTimeout}, nil
}

// PanicError 保存运行或关闭回调以及停机日志（Operation 为 "log"）的 panic 和堆栈。
type PanicError struct {
	Service   string
	Operation string
	Value     any
	Stack     []byte
}

func (e *PanicError) Error() string {
	return fmt.Sprintf("apprun: service %q %s panic: %v", e.Service, e.Operation, e.Value)
}

// serviceError 延后生成错误文本，避免自定义 Error/Format 阻塞关闭控制协程。
type serviceError struct {
	name      string
	operation string
	err       error
}

func (e *serviceError) Error() string {
	return fmt.Sprintf("apprun: service %q %s: %v", e.name, e.operation, e.err)
}

func (e *serviceError) Unwrap() error { return e.err }

// Register 登记名称唯一的服务；运行开始后不能追加登记。
func (m *Manager) Register(service Service) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.started {
		return ErrStarted
	}
	if service.Name == "" || strings.TrimSpace(service.Name) != service.Name || service.Run == nil || service.Stop == nil || service.Wait == nil || service.Cancel == nil {
		return fmt.Errorf("%w: %q requires a name, Run, Stop, Wait and Cancel", ErrInvalidService, service.Name)
	}
	for _, existing := range m.services {
		if existing.Name == service.Name {
			return fmt.Errorf("%w: %q", ErrDuplicateService, service.Name)
		}
	}
	m.services = append(m.services, service)
	return nil
}

// Run 等待 ctx 取消或任一服务退出，统一停收并在同一个期限内等待全部服务排空。
// ctx 只通知管理器，不提前取消业务；预取消也会停收已登记服务，但不启动 Run。
// 超时通知未完成服务 Cancel 并返回 ErrShutdownTimeout；入口随后有界回收资源并退出。
func (m *Manager) Run(ctx context.Context) error { return m.run(ctx, nil) }

type serviceRun struct {
	service  Service
	stopping atomic.Bool
	logging  atomic.Bool
	done     chan struct{}
	err      error // 仅在 done 关闭后读取。
	// 只有管理器收集结果时更新关闭阶段和取消状态。pending 为空表示关闭流程已结束。
	pending    string
	cancelSent bool
}

func (s *serviceRun) wrapError(operation string, err error) error {
	if err == nil {
		return nil
	}
	// call 已为当前服务与阶段生成带完整前缀的 PanicError，避免重复包装前缀。
	if panicErr, _ := err.(*PanicError); panicErr != nil && panicErr.Service == s.service.Name && panicErr.Operation == operation {
		return err
	}
	return &serviceError{
		name:      s.service.Name,
		operation: operation,
		err:       err,
	}
}

type shutdownResult struct {
	state     *serviceRun
	operation string
	err       error
	late      bool
}

func (m *Manager) run(ctx context.Context, onStop func()) error {
	if ctx == nil {
		return ErrNilContext
	}
	m.mu.Lock()
	if m.started {
		m.mu.Unlock()
		return ErrStarted
	}
	if len(m.services) == 0 {
		m.mu.Unlock()
		return ErrNoServices
	}
	timeout := m.shutdownTimeout
	if timeout == 0 {
		timeout = defaultShutdownTimeout
	}
	m.started = true
	services := m.services
	m.services = nil
	m.mu.Unlock()

	runs := make([]*serviceRun, len(services))
	exited := make(chan struct{}, len(services))
	for i, service := range services {
		state := &serviceRun{
			service: service,
			done:    make(chan struct{}),
		}
		runs[i] = state
		if ctx.Err() != nil {
			close(state.done)
			continue
		}
		go func() {
			err := call(service.Name, "run", service.Run)
			if err == nil && !state.stopping.Load() {
				err = ErrUnexpectedExit
			}
			state.err = err
			close(state.done)
			exited <- struct{}{}
		}()
	}
	select {
	case <-ctx.Done():
	case <-exited:
	}
	drainCtx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	deadline, _ := drainCtx.Deadline()
	if onStop != nil {
		onStop()
	}
	// 先标记全部服务，再发停收，避免先停服务引起其他 Run 返回被误判为意外退出。
	for _, state := range runs {
		state.stopping.Store(true)
		state.pending = "stop"
	}
	results := make(chan shutdownResult, 3*len(runs))
	for _, state := range runs {
		go func() {
			// 迟到错误仍可被收集，但不能推进阶段。超时后宿主可能已开始回收资源。
			report := func(operation string, err error) bool {
				late := !time.Now().Before(deadline)
				// 统一超时汇总会报告该服务的等待超时，包装或组合错误仍须保留。
				if late && operation == "wait" && err == context.DeadlineExceeded {
					return false
				}
				results <- shutdownResult{
					state:     state,
					operation: operation,
					err:       state.wrapError(operation, err),
					late:      late,
				}
				return !late
			}
			started := time.Now()
			stopErr := call(state.service.Name, "stop", state.service.Stop)
			if !report("stop", stopErr) {
				return
			}
			waitErr := call(state.service.Name, "wait", func() error { return state.service.Wait(drainCtx) })
			if !report("wait", waitErr) {
				return
			}
			// Run 的返回和实际业务排空分别确认，不能用监听器退出代替 Handler 完成。
			select {
			case <-state.done:
			case <-drainCtx.Done():
				return
			}
			if drainCtx.Err() != nil {
				return
			}
			state.logging.Store(true)
			logErr := state.logStopped(ctx, started, stopErr, waitErr)
			// 只发布期限内完成的结果，避免日志超时后的迟到结果掩盖真正的超时。
			if !time.Now().Before(deadline) {
				return
			}
			results <- shutdownResult{
				state:     state,
				operation: "log",
				err:       logErr,
			}
		}()
	}
	var errs []error
	cancelService := func(state *serviceRun) {
		if state.cancelSent {
			return
		}
		// Wait 失败后 Run 仍可能超时。即使 Cancel panic，也不重复调用。
		state.cancelSent = true
		if err := call(state.service.Name, "cancel", func() error {
			state.service.Cancel()
			return nil
		}); err != nil {
			errs = append(errs, err)
		}
	}
	remaining := len(runs)
	collect := func(result shutdownResult) {
		if result.err != nil {
			errs = append(errs, result.err)
		}
		if result.late {
			return
		}
		state := result.state
		switch result.operation {
		case "stop":
			state.pending = "wait"
		case "wait":
			state.pending = "run"
			// Run 可能依赖取消通知才能退出，不能等到共享期限耗尽再取消。
			if result.err != nil {
				cancelService(state)
			}
		case "log":
			state.pending = ""
			remaining--
		}
	}
	for remaining > 0 && drainCtx.Err() == nil {
		select {
		case result := <-results:
			collect(result)
		case <-drainCtx.Done():
		}
	}
	// 只读取已经发布的结果，迟到发送由缓冲承接，不延长退出期限。
	for len(results) > 0 {
		collect(<-results)
	}
	// 计时器可能在结果入队后、收集完成前到期；已全部完成时不再追加超时错误。
	if remaining > 0 && drainCtx.Err() != nil {
		errs = append(errs, ErrShutdownTimeout, drainCtx.Err())
		for _, state := range runs {
			if state.pending != "" {
				operation := state.pending
				if operation == "run" && state.logging.Load() {
					operation = "log"
				}
				errs = append(errs, fmt.Errorf("apprun: service %q %s: %w", state.service.Name, operation, drainCtx.Err()))
				cancelService(state)
			}
		}
	}
	for _, state := range runs {
		select {
		case <-state.done:
			if state.err != nil {
				errs = append(errs, state.wrapError("run", state.err))
			}
		default:
		}
	}
	return errors.Join(errs...)
}

// 日志异常随完成结果上报，排空状态仍由 Wait 决定。
func (s *serviceRun) logStopped(ctx context.Context, started time.Time, stopErr, waitErr error) error {
	return call(s.service.Name, "log", func() error {
		logit.Info(ctx, "AppServiceStopped",
			logit.Str("service", s.service.Name),
			logit.Dur("duration", time.Since(started)),
			logit.Defer("err", func() logit.Field {
				return shutdownErrorField(stopErr, waitErr, s.err)
			}),
		)
		return nil
	})
}

// 逐项生成日志文本，一个错误的 Error 方法 panic 时仍能记录其余错误。
func shutdownErrorField(errs ...error) logit.Field {
	var messages []string
	for _, err := range errs {
		if err != nil {
			messages = append(messages, shutdownErrorText(err))
		}
	}
	if len(messages) == 0 {
		return logit.Err(nil)
	}
	return logit.Str("err", strings.Join(messages, "\n"))
}

func shutdownErrorText(err error) (message string) {
	defer func() {
		if recover() != nil {
			message = "<panic in Error()>"
		}
	}()
	return err.Error()
}

func call(name, operation string, fn func() error) (err error) {
	defer func() {
		if value := recover(); value != nil {
			panicErr := &PanicError{
				Service:   name,
				Operation: operation,
				Value:     value,
				Stack:     debug.Stack(),
			}
			err = panicErr
		}
	}()
	return fn()
}
