package logit

import (
	"context"
	"fmt"
	"sync"
)

type fieldStoresKey struct{}

const (
	ordinaryIndex = iota
	metaIndex
)

// 两组存储共用一个 context 节点，分别加锁和追加，派生 context 共享同一实例。
type fieldStores [2]fieldStore

// ctxField 是存进 context 的字段:Field 本体 + 可见性掩码。
// vis 决定该字段在哪些级别的日志行输出(AddDebugField 等设置),默认全级别可见。
type ctxField struct {
	field Field
	vis   Level
}

// fieldStore 按添加顺序存储字段,同名 key 保留每次添加的值。
type fieldStore struct {
	mu     sync.RWMutex
	fields []ctxField
}

// appendVisible 按添加顺序追加在 lineLevel 级别可见的字段。
func (s *fieldStore) appendVisible(dst []Field, lineLevel Level) []Field {
	s.mu.RLock()
	for i := range s.fields {
		if s.fields[i].vis.Is(lineLevel) {
			dst = append(dst, s.fields[i].field)
		}
	}
	s.mu.RUnlock()
	return dst
}

func storesFromContext(ctx context.Context) *fieldStores {
	if ctx == nil {
		return nil
	}
	stores, _ := ctx.Value(fieldStoresKey{}).(*fieldStores)
	return stores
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
	return context.WithValue(parent, fieldStoresKey{}, &fieldStores{})
}

// AddField 向普通作用域添加所有级别可见的字段。
// ctx 未初始化字段存储时 panic，可通过 WithContext、NewContextScope 或 NewRequestScope 初始化。
// 保留字段名也会 panic。
func AddField(ctx context.Context, fields ...Field) {
	mustStore(ctx, ordinaryIndex).addFields(AllLevels, fields)
}

// AddDebugField 添加仅 Debug 级别日志行可见的字段(敏感调试信息不漏进 Info 日志)。
// 保留字段名会 panic。
func AddDebugField(ctx context.Context, fields ...Field) {
	mustStore(ctx, ordinaryIndex).addFields(DebugLevel, fields)
}

// AddMeta 向 meta 作用域添加字段(全级别可见,派生 context 共享)。
// 保留字段名会 panic。
func AddMeta(ctx context.Context, fields ...Field) {
	mustStore(ctx, metaIndex).addFields(AllLevels, fields)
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

func mustStore(ctx context.Context, index int) *fieldStore {
	if stores := storesFromContext(ctx); stores != nil {
		return &stores[index]
	}
	panic(fmt.Sprintf("logit: context not initialized, call logit.WithContext first (missing %v store)", index))
}

// appendVisibleFields 是编码热路径:按"meta 作用域在前、普通作用域在后"的顺序,
// 把在 lineLevel 级别可见的字段依次追加到 dst。
func appendVisibleFields(dst []Field, ctx context.Context, lineLevel Level) []Field {
	stores := storesFromContext(ctx)
	if stores == nil {
		return dst
	}
	dst = stores[metaIndex].appendVisible(dst, lineLevel)
	dst = stores[ordinaryIndex].appendVisible(dst, lineLevel)
	return dst
}
