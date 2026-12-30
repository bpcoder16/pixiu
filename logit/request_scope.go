package logit

import (
	"context"
	"fmt"
	"time"
)

// requestScope 将字段、计时和首个 meta 字段放在同一节点，避免逐层创建 context。
type requestScope struct {
	context.Context
	stores    fieldStores
	timing    durationState
	firstMeta [1]ctxField
}

// NewRequestScope 为独立请求创建全新的日志字段和计时状态。
// 保留 parent 的取消、期限、命名 Logger 和其他值。parent 为 nil 时 panic。
// 最多传一个 logID，传入多个时仅使用首个参数，多余参数会被忽略。省略时不继承也不生成 ID，显式传入空串会记录但不传播。
// 需要新 ID 时调用 NewRequestScope(parent, NewLogID())。
func NewRequestScope(parent context.Context, logID ...string) context.Context {
	if parent == nil {
		panic("logit: nil parent context")
	}
	scope := &requestScope{Context: parent}
	scope.timing.started = time.Now()
	// 返回前仅构造方可见。未传 ID 时也可供首次 AddMeta 复用。
	meta := &scope.stores[metaIndex]
	meta.fields = scope.firstMeta[:0]
	if len(logID) > 0 {
		meta.fields = append(meta.fields, ctxField{
			field: Str(LogId, logID[0]),
			vis:   AllLevels,
		})
	}
	return scope
}

func (s *requestScope) Value(key any) any {
	switch key.(type) {
	case fieldStoresKey:
		return &s.stores
	case startKey:
		return &s.timing
	default:
		return s.Context.Value(key)
	}
}

// Format 避免 fmt 展开请求字段或在并发写入时读取可变状态。
func (*requestScope) Format(state fmt.State, _ rune) {
	fmt.Fprint(state, "logit.RequestScope")
}
