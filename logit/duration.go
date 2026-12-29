package logit

import (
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

type downstreamDuration struct {
	name     string // 登记时只存前缀，汇总时在副本上追加序号。
	duration time.Duration
}

// WithStart 在 ctx 中记录首次调用的时间点；已有起点时原样返回。
// 下游记录空间在首次登记时分配，不要求预先调用 WithContext。
func WithStart(ctx context.Context) context.Context {
	if durationFromContext(ctx) != nil {
		return ctx
	}
	return NewDurationScope(ctx)
}

// NewDurationScope 创建独立起点和下游耗时记录，保留 parent 的取消、期限及其他值。
// 嵌套的独立工作使用此入口;普通派生仍用 WithStart 保留首次计时。
func NewDurationScope(parent context.Context) context.Context {
	return context.WithValue(parent, startKey{}, &durationState{
		started: time.Now(),
	})
}

func durationFromContext(ctx context.Context) *durationState {
	if ctx == nil {
		return nil
	}
	state, _ := ctx.Value(startKey{}).(*durationState)
	return state
}

// AddDownstreamDurationAuto 自动为一次下游调用生成请求内唯一的 prefix_序号；
// 空 prefix、self、total 会 panic；有效 prefix 在 ctx 没有 WithStart 时跳过。
// 适合基础功能模块在不要求业务启用耗时统计时调用。
func AddDownstreamDurationAuto(ctx context.Context, prefix string, duration time.Duration) {
	if prefix == "" || prefix == "self" || prefix == "total" {
		panic("logit: invalid downstream duration prefix " + prefix)
	}
	state := durationFromContext(ctx)
	if state == nil {
		return
	}
	state.mu.Lock()
	// 首次登记时预留少量空间，避免常见的多次下游调用在锁内连续扩容。
	if state.downstream == nil {
		state.downstream = make([]downstreamDuration, 0, 8)
	}
	state.downstream = append(state.downstream, downstreamDuration{
		name:     prefix,
		duration: duration,
	})
	state.mu.Unlock()
}

// durationFields 从请求级耗时记录获取一致快照，再按耗时和名称输出下游、自身和总耗时。
func durationFields(fields []Field, state *durationState) []Field {
	state.mu.RLock()
	total := time.Since(state.started)
	snapshot := state.downstream
	state.mu.RUnlock()

	// 下游记录只追加，已有元素不再修改。锁外复制后按原下标编号，排序仅作用于副本。
	entries := slices.Clone(snapshot)
	for i := range entries {
		entries[i].name = entries[i].name + "_" + strconv.Itoa(i+1)
	}
	slices.SortFunc(entries, func(a, b downstreamDuration) int {
		if a.duration < b.duration {
			return -1
		}
		if a.duration > b.duration {
			return 1
		}
		return strings.Compare(a.name, b.name)
	})

	// 创建新切片，避免改写调用方传入字段的空余容量。
	result := make([]Field, len(fields), len(fields)+len(entries)+2)
	copy(result, fields)
	var downstreamTotal time.Duration
	for _, entry := range entries {
		result = append(result, Dur(entry.name+"_duration_ms", entry.duration))
		downstreamTotal += entry.duration
	}
	return append(result, Dur("self_duration_ms", total-downstreamTotal), Dur("total_duration_ms", total))
}
