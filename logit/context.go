package logit

import (
	"context"
	"fmt"
	"sync"
	"time"
)

// 两类字段始终同时创建。共用一个 context 节点，分别加锁和追加。
type storesKey struct{}
type fieldStores [2]fieldStore

type ctxKey int

const (
	ctxKeyFields ctxKey = iota
	ctxKeyMeta
)

// ctxField 是存进 context 的字段:Field 本体 + 可见性掩码。
// vis 决定该字段在哪些级别的日志行输出(AddDebugField 等设置),默认全级别可见。
type ctxField struct {
	field Field
	vis   Level
}

// fieldStore 按添加顺序存储字段,同名 key 保留每次添加的值。
// 挂在 context 上的是 *fieldStore,对其的修改对共享同一 store 的所有 ctx 立即可见。
type fieldStore struct {
	mu     sync.RWMutex
	fields []ctxField
}

// rangeFields 按添加顺序遍历字段。
func (s *fieldStore) rangeFields(fn func(f ctxField)) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, f := range s.fields {
		fn(f)
	}
}

func storesFromContext(ctx context.Context) *fieldStores {
	if ctx == nil {
		return nil
	}
	stores, _ := ctx.Value(storesKey{}).(*fieldStores)
	return stores
}

func findStore(ctx context.Context, key ctxKey) *fieldStore {
	if stores := storesFromContext(ctx); stores != nil {
		return &stores[key]
	}
	return nil
}

// WithContext 初始化 ctx 的字段存储(普通 + meta 双作用域),已初始化则原样返回。
// 之后才可调用 AddField/AddMeta 等可变 API;服务入口处调用一次即可。
func WithContext(ctx context.Context) context.Context {
	if storesFromContext(ctx) != nil {
		return ctx
	}
	return NewContextScope(ctx)
}

// NewContextScope 在保留 parent 取消与其他值的同时创建独立日志字段存储。
// 消息等并发入口不能复用 parent 的可变字段存储，否则字段会跨消息累积。
func NewContextScope(parent context.Context) context.Context {
	return context.WithValue(parent, storesKey{}, new(fieldStores))
}

type requestScope struct {
	parent context.Context
	stores fieldStores
	timing durationState
	meta   [1]ctxField
}

// NewRequestScope 为请求创建独立的普通字段、Meta 和计时状态，保留父级取消、期限和其他值。
// 调用方最多传一个 LogID，省略时不继承或生成 ID。传入的值原样写入 Meta，空字符串不参与传播。
// 需要新 ID 时使用 NewRequestScope(parent, NewLogID())。请求结束时用 InfoDuration 汇总。
func NewRequestScope(parent context.Context, logID ...string) context.Context {
	s := &requestScope{parent: parent}
	s.timing.started = time.Now()
	if len(logID) == 0 {
		s.stores[ctxKeyMeta].fields = s.meta[:0]
	} else {
		// 作用域尚未对外可见，直接初始化预留的首个 Meta 字段，无需加锁。
		s.meta[0] = ctxField{field: Str(LogId, logID[0]), vis: AllLevels}
		s.stores[ctxKeyMeta].fields = s.meta[:]
	}
	return s
}

// Format 固定输出作用域名称，避免 fmt 通过反射读取并发更新的字段或泄露敏感信息。
func (*requestScope) Format(state fmt.State, _ rune) {
	fmt.Fprint(state, "logit.RequestScope")
}

func (s *requestScope) Deadline() (time.Time, bool) { return s.parent.Deadline() }
func (s *requestScope) Done() <-chan struct{}       { return s.parent.Done() }
func (s *requestScope) Err() error                  { return s.parent.Err() }

func (s *requestScope) Value(key any) any {
	switch key.(type) {
	case storesKey:
		return &s.stores
	case startKey:
		return &s.timing
	default:
		return s.parent.Value(key)
	}
}

// AddField 向普通作用域添加所有级别可见的字段。
// ctx 必须已通过 WithContext、NewContextScope 或 NewRequestScope 初始化日志字段存储。
// 未初始化或使用保留字段名都会 panic。
func AddField(ctx context.Context, fields ...Field) {
	mustStore(ctx, ctxKeyFields).addFields(AllLevels, fields)
}

// AddDebugField 添加仅 Debug 级别日志行可见的字段(敏感调试信息不漏进 Info 日志)。
// 保留字段名会 panic。
func AddDebugField(ctx context.Context, fields ...Field) {
	mustStore(ctx, ctxKeyFields).addFields(DebugLevel, fields)
}

// AddMeta 向 meta 作用域添加字段(全级别可见,派生 context 共享)。
// 保留字段名会 panic。
func AddMeta(ctx context.Context, fields ...Field) {
	mustStore(ctx, ctxKeyMeta).addFields(AllLevels, fields)
}

func (s *fieldStore) addFields(vis Level, fields []Field) {
	if len(fields) == 0 {
		return
	}
	// 先验证整批字段，避免遇到无效键时已写入前面的字段。
	for _, f := range fields {
		rejectReservedField(f.Key)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, f := range fields {
		s.fields = append(s.fields, ctxField{field: f, vis: vis})
	}
}

func mustStore(ctx context.Context, key ctxKey) *fieldStore {
	if s := findStore(ctx, key); s != nil {
		return s
	}
	panic(fmt.Sprintf("logit: context not initialized, call logit.WithContext first (missing %v store)", key))
}

// eachVisible 是编码热路径:按"meta 作用域在前、普通作用域在后"的顺序,
// 把在 lineLevel 级别可见的字段依次交给 fn。
func eachVisible(ctx context.Context, lineLevel Level, fn func(f Field)) {
	walk := func(s *fieldStore) {
		s.rangeFields(func(cf ctxField) {
			if cf.vis.Is(lineLevel) {
				fn(cf.field)
			}
		})
	}
	if stores := storesFromContext(ctx); stores != nil {
		walk(&stores[ctxKeyMeta])
		walk(&stores[ctxKeyFields])
	}
}
