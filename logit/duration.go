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
	prefix   string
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

// WithoutDuration 屏蔽当前分支的计时和下游耗时登记，保留父级取消、期限、日志字段和 Logger 路由。
// 不修改父级已有记录。parent 未启用计时时原样返回，为 nil 时 panic。
// 需要在此分支独立计时时可再次调用 WithStart。
func WithoutDuration(parent context.Context) context.Context {
	if parent == nil {
		panic("logit: nil parent context")
	}
	if durationFromContext(parent) == nil {
		return parent
	}
	// 用同一个私有键遮住起点，避免长流中的下游调用持续追加到父级。
	return context.WithValue(parent, startKey{}, nil)
}

func durationFromContext(ctx context.Context) *durationState {
	if ctx == nil {
		return nil
	}
	state, _ := ctx.Value(startKey{}).(*durationState)
	return state
}

// AddDownstreamDurationAuto 自动为一次下游调用生成请求内唯一的 prefix_序号；
// 空 prefix、self、total 会 panic；有效 prefix 在 ctx 未启用计时时跳过。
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
		prefix:   prefix,
		duration: duration,
	})
	state.mu.Unlock()
}

const durationSuffix = "_duration_ms"

func snapshotDuration(state *durationState) ([]downstreamDuration, time.Duration) {
	state.mu.RLock()
	total := time.Since(state.started)
	snapshot := state.downstream
	state.mu.RUnlock()
	return snapshot, total
}

// durationFields 从请求级耗时记录获取一致快照，返回含调用点字段、下游、自身和总耗时的新切片。
func durationFields(fields []Field, state *durationState) []Field {
	snapshot, total := snapshotDuration(state)
	// 分配独立切片，保留调用方原切片的顺序和空余容量。
	out := make([]Field, len(fields), len(fields)+len(snapshot)+2)
	copy(out, fields)
	return appendDurationSnapshot(out, snapshot, total)
}

// appendDurationSnapshot 将已快照的下游耗时排序并追加到 dst，最后追加 self 和 total 耗时。
func appendDurationSnapshot(dst []Field, snapshot []downstreamDuration, total time.Duration) []Field {
	if len(snapshot) == 0 {
		return append(dst,
			Dur("self_duration_ms", total),
			Dur("total_duration_ms", total),
		)
	}
	if len(snapshot) == 1 {
		downstreamTotal := snapshot[0].duration
		return append(dst,
			Dur(snapshot[0].prefix+"_1"+durationSuffix, downstreamTotal),
			Dur("self_duration_ms", total-downstreamTotal),
			Dur("total_duration_ms", total),
		)
	}
	// 记录只追加，锁外可读已有元素。只排序本次追加的下游段。
	start := len(dst)
	// 汇总大小已知，按需扩容，避免自动扩容让本可复用的切片超过入池上限。
	if need := start + len(snapshot) + 2; need > cap(dst) {
		grown := make([]Field, start, need)
		copy(grown, dst)
		dst = grown
	}
	dst = dst[:start+len(snapshot)]
	downstream := dst[start:]
	downstreamTotal := fillDownstreamFields(downstream, snapshot)
	slices.SortFunc(downstream, func(a, b Field) int {
		if time.Duration(a.num) < time.Duration(b.num) {
			return -1
		}
		if time.Duration(a.num) > time.Duration(b.num) {
			return 1
		}
		// 同耗时按原始名称排序，带上后缀会把 db_10 排在 db_1 前面。
		return strings.Compare(a.Key[:len(a.Key)-len(durationSuffix)], b.Key[:len(b.Key)-len(durationSuffix)])
	})
	return append(dst,
		Dur("self_duration_ms", total-downstreamTotal),
		Dur("total_duration_ms", total),
	)
}

// fillDownstreamFields 按登记顺序生成字段，所有键共享本次汇总的字符串存储。
func fillDownstreamFields(dst []Field, entries []downstreamDuration) time.Duration {
	// 按最大编号的位数预留容量，避免逐条拼接和扩容。
	var digits [20]byte
	width := len(strconv.AppendInt(digits[:0], int64(len(entries)), 10))
	size := len(entries) * (1 + width + len(durationSuffix))
	for _, entry := range entries {
		size += len(entry.prefix)
	}
	var keys strings.Builder
	keys.Grow(size)
	var total time.Duration
	for i, entry := range entries {
		start := keys.Len()
		keys.WriteString(entry.prefix)
		keys.WriteByte('_')
		keys.Write(strconv.AppendInt(digits[:0], int64(i+1), 10))
		keys.WriteString(durationSuffix)
		dst[i] = Dur(keys.String()[start:], entry.duration)
		total += entry.duration
	}
	return total
}
