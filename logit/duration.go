package logit

import (
	"cmp"
	"context"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

type startKey struct{}

type durationState struct {
	started    time.Time
	mu         sync.RWMutex
	downstream []downstreamDuration
}

// WithoutDuration 屏蔽父级计时和下游记录，保留日志字段、取消和期限。
// 长流需要消息级计时时，用 NewRequestScope 创建独立作用域并显式传入要沿用的 LogID。
func WithoutDuration(parent context.Context) context.Context {
	return context.WithValue(parent, startKey{}, (*durationState)(nil))
}

func durationFromContext(ctx context.Context) *durationState {
	if ctx == nil {
		return nil
	}
	state, _ := ctx.Value(startKey{}).(*durationState)
	return state
}

// AddDownstreamDurationAuto 自动为一次下游调用生成请求内唯一的 prefix_序号；
// 空 prefix、self、total 始终会 panic；有效 prefix 在 ctx 未启用计时时跳过登记。
// 在独立请求入口调用 NewRequestScope 启用计时。
// prefix 会保留到计时作用域释放，建议使用简短、稳定的标识。
func AddDownstreamDurationAuto(ctx context.Context, prefix string, duration time.Duration) {
	if prefix == "" || prefix == "self" || prefix == "total" {
		panic("logit: invalid downstream duration prefix " + prefix)
	}
	state := durationFromContext(ctx)
	if state == nil {
		return
	}
	state.mu.Lock()
	defer state.mu.Unlock()
	state.downstream = append(state.downstream, downstreamDuration{prefix: prefix, duration: duration})
}

const durationSuffix = "_duration_ms"

type downstreamDuration struct {
	prefix   string
	duration time.Duration
}

// appendDurationFields 将调用点字段和耗时追加到调用方指定的缓冲区。
// 自定义 Logger 使用独立切片，内置 Logger 可复用行缓冲区。
func appendDurationFields(dst, fields []Field, state *durationState) []Field {
	// 在同一读锁内采样，避免总耗时早于快照中的最新记录。记录只追加，锁外可安全读取。
	state.mu.RLock()
	entries := state.downstream
	total := time.Since(state.started)
	state.mu.RUnlock()

	result := slices.Grow(dst, len(fields)+len(entries)+2)
	result = append(result, fields...)
	var downstreamTotal time.Duration
	switch len(entries) {
	case 0:
	case 1:
		downstreamTotal = entries[0].duration
		result = append(result, Dur(entries[0].prefix+"_1"+durationSuffix, downstreamTotal))
	default:
		result, downstreamTotal = appendDownstreamFields(result, entries)
	}
	return append(result, Dur("self_duration_ms", total-downstreamTotal), Dur("total_duration_ms", total))
}

// appendDownstreamFields 为多条记录一次分配字段名存储，排序前按登记位置编号。
func appendDownstreamFields(result []Field, entries []downstreamDuration) ([]Field, time.Duration) {
	// 先计入分隔符和一位序号，再补齐 10、100 等边界之后增加的位数。
	size := len(entries) * (2 + len(durationSuffix))
	for power := 10; power <= len(entries); power *= 10 {
		size += len(entries) - power + 1
	}
	for _, entry := range entries {
		size += len(entry.prefix)
	}
	var keys strings.Builder
	keys.Grow(size)
	var digits [20]byte
	var downstreamTotal time.Duration
	start := len(result)
	for i, entry := range entries {
		offset := keys.Len()
		keys.WriteString(entry.prefix)
		keys.WriteByte('_')
		keys.Write(strconv.AppendInt(digits[:0], int64(i+1), 10))
		keys.WriteString(durationSuffix)
		result = append(result, Dur(keys.String()[offset:], entry.duration))
		downstreamTotal += entry.duration
	}
	slices.SortFunc(result[start:], func(a, b Field) int {
		if a.num != b.num {
			return cmp.Compare(int64(a.num), int64(b.num))
		}
		// 同耗时时按不含后缀的名称排序，保留第 1 次排在第 10 次之前的语义。
		return strings.Compare(a.Key[:len(a.Key)-len(durationSuffix)], b.Key[:len(b.Key)-len(durationSuffix)])
	})
	return result, downstreamTotal
}
