package named

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
)

// Registry 管理一个模块的可关闭命名客户端及默认引用。通过 New 创建，首次使用后不得复制。
// 启动阶段由调用方串行初始化；全部初始化完成后再启动业务，停止使用客户端后再关闭。
// CloseAll 不与 Create、CreateDefault 并发，否则可能遗漏仍在构造中的客户端。
type Registry[T interface{ Close() error }] struct {
	module        string
	clients       sync.Map // name → T
	defaultClient atomic.Pointer[T]
	closed        atomic.Bool
	closeOnce     sync.Once
	closeErr      error
}

// New 创建模块专用的命名注册表。
func New[T interface{ Close() error }](module string) *Registry[T] {
	return &Registry[T]{module: module}
}

// Create 构造并登记客户端。已登记的名称不再构造；构造失败不占用名称。
// 调用方须在启动阶段串行初始化，未登记成功的客户端立即关闭。
// build 不可为 nil，成功时须返回新建且由本次调用独占的非 nil 客户端，失败时须自行清理部分资源。
// 初始化完成后不得再调用；CloseAll 不等待正在构造的客户端。
func (r *Registry[T]) Create(name string, build func() (T, error)) (T, error) {
	var zero T
	if r.closed.Load() {
		return zero, fmt.Errorf("%s: named clients closed", r.module)
	}
	// 预检只避免已知重复名称再次建连；最终登记结果由 LoadOrStore 决定。
	if _, exists := r.clients.Load(name); exists {
		return zero, fmt.Errorf("%s: client %q is already registered", r.module, name)
	}
	client, err := build()
	if err != nil {
		return zero, err
	}
	if _, loaded := r.clients.LoadOrStore(name, client); loaded {
		duplicateErr := fmt.Errorf("%s: client %q is already registered", r.module, name)
		if closeErr := client.Close(); closeErr != nil {
			return zero, errors.Join(
				duplicateErr,
				fmt.Errorf("%s: close duplicate client %q: %w", r.module, name, closeErr),
			)
		}
		return zero, duplicateErr
	}
	return client, nil
}

// CreateDefault 构造并按 name 登记默认客户端；已有默认实例时不再构造。
// 默认实例同时在命名表中登记，构造失败或名称冲突不占用默认位置。
// 调用方须串行执行 Create 和 CreateDefault；build 和生命周期约束与 Create 相同。
func (r *Registry[T]) CreateDefault(name string, build func() (T, error)) (T, error) {
	var zero T
	if r.closed.Load() {
		return zero, fmt.Errorf("%s: named clients closed", r.module)
	}
	if r.defaultClient.Load() != nil {
		return zero, fmt.Errorf("%s: default client is already registered", r.module)
	}
	client, err := r.Create(name, build)
	if err != nil {
		return zero, err
	}
	// 默认引用仅是命名实例的别名，统一关闭只遍历命名表。
	r.defaultClient.Store(&client)
	return client, nil
}

// MustDefault 返回默认客户端；未初始化或关闭开始后 panic。
func (r *Registry[T]) MustDefault() T {
	client := r.defaultClient.Load()
	if r.closed.Load() {
		panic(r.module + ": named clients closed")
	}
	if client == nil {
		panic(r.module + ": default client is not registered")
	}
	return *client
}

// MustGet 返回命名客户端；不存在或关闭开始后 panic。
func (r *Registry[T]) MustGet(name string) T {
	value, exists := r.clients.Load(name)
	if r.closed.Load() {
		panic(r.module + ": named clients closed")
	}
	if !exists {
		panic(fmt.Sprintf("%s: client %q is not registered", r.module, name))
	}
	return value.(T)
}

// 读取汇总错误时才格式化 panic 值，避免在回收期间调用其格式化方法。
type closePanicError struct {
	module string
	name   string
	value  any
}

func (e *closePanicError) Error() string {
	return fmt.Sprintf("%s: close client %q: panic: %v", e.module, e.name, e.value)
}

// CloseAll 并发关闭独立客户端，等待全部结束后汇总具名错误。
// 若有回调 panic，仅执行关闭的调用方在发布汇总错误后重抛最先记录的 panic 值。
// 并发 panic 的记录顺序不确定。并发等待方和后续调用返回同一汇总错误。
// 关闭回调不得递归调用同一注册表的 CloseAll 或调用 runtime.Goexit。
func (r *Registry[T]) CloseAll() error {
	var panicValue any
	r.closeOnce.Do(func() {
		r.closed.Store(true)
		r.defaultClient.Store(nil)
		r.closeErr, panicValue = r.closeClients()
	})
	// Once 已发布关闭结果，只有实际执行回调的调用方持有 panic 值。
	if panicValue != nil {
		panic(panicValue)
	}
	return r.closeErr
}

func (r *Registry[T]) closeClients() (error, any) {
	type entry struct {
		name   string
		client T
		err    error
	}
	var clients []entry
	r.clients.Range(func(name, value any) bool {
		r.clients.Delete(name)
		clients = append(clients, entry{
			name:   name.(string),
			client: value.(T),
		})
		return true
	})
	switch len(clients) {
	case 0:
		return nil, nil
	case 1:
		err, value := r.closeClient(clients[0].name, clients[0].client)
		return errors.Join(err), value
	}

	var wg sync.WaitGroup
	var firstPanic any
	var panicOnce sync.Once
	for i := range clients {
		c := &clients[i]
		wg.Go(func() {
			err, value := r.closeClient(c.name, c.client)
			if value != nil {
				// recover 后可能发生调度切换，以最先进入 Once 回调的值为准。
				panicOnce.Do(func() { firstPanic = value })
			}
			c.err = err
		})
	}
	wg.Wait()

	var errs []error
	for _, c := range clients {
		if c.err != nil {
			errs = append(errs, c.err)
		}
	}
	return errors.Join(errs...), firstPanic
}

func (r *Registry[T]) closeClient(name string, client T) (err error, panicValue any) {
	defer func() {
		if value := recover(); value != nil {
			panicValue = value
			err = &closePanicError{
				module: r.module,
				name:   name,
				value:  value,
			}
		}
	}()
	if err := client.Close(); err != nil {
		return fmt.Errorf("%s: close client %q: %w", r.module, name, err), nil
	}
	return nil, nil
}
