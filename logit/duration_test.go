package logit

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func TestWithoutDurationPreservesParentAndFields(t *testing.T) {
	type key struct{}
	base, cancel := context.WithTimeout(context.WithValue(t.Context(), key{}, "kept"), time.Minute)
	defer cancel()
	logger, output := newTestLogger(t)
	SetNamed(t.Name(), logger)
	defer namedLoggers.Delete(t.Name())
	parent := NewRequestScope(WithLoggerName(base, t.Name()), "trace")
	AddField(parent, Str("stream", "events"))
	AddDownstreamDurationAuto(parent, "db", time.Millisecond)

	stream := WithoutDuration(parent)
	deadline, ok := stream.Deadline()
	wantDeadline, _ := parent.Deadline()
	if !ok || !deadline.Equal(wantDeadline) || stream.Value(key{}) != "kept" {
		t.Fatal("屏蔽计时后未保留父级期限或上下文值")
	}
	if id, ok := LogIDFromContext(stream); !ok || id != "trace" {
		t.Fatalf("传播 ID = %q, %v", id, ok)
	}
	child, stop := context.WithCancel(stream)
	defer stop()
	AddField(child, Str("stage", "read"))
	AddDownstreamDurationAuto(child, "ignored", time.Millisecond)
	InfoDuration(child, "event")
	if got := output.String(); !strings.Contains(got, "logId=[trace] stream=[events] stage=[read] msg=[event]") || strings.Contains(got, "_duration_ms") {
		t.Fatalf("屏蔽计时后的日志不符合预期: %q", got)
	}

	output.Reset()
	AddDownstreamDurationAuto(parent, "cache", time.Millisecond)
	InfoDuration(parent, "done")
	got := output.String()
	if !strings.Contains(got, "stage=[read]") || !strings.Contains(got, "db_1_duration_ms=") ||
		!strings.Contains(got, "cache_2_duration_ms=") || strings.Contains(got, "ignored") {
		t.Fatalf("父级的共享字段或耗时记录异常: %q", got)
	}
	cancel()
	if child.Err() != context.Canceled {
		t.Fatal("未继承父级取消")
	}
}

func TestWithoutDurationRestart(t *testing.T) {
	base := t.Context()
	parent := WithStart(base)
	stream := WithoutDuration(parent)
	if WithoutDuration(base) != base || WithoutDuration(stream) != stream {
		t.Fatal("没有计时时应复用原 context")
	}
	restarted := WithStart(stream)
	AddDownstreamDurationAuto(restarted, "db", time.Millisecond)
	if durationFromContext(stream) != nil || len(durationFromContext(parent).downstream) != 0 {
		t.Fatal("重新计时影响了原作用域")
	}
	if got := durationFields(nil, durationFromContext(restarted))[0].Key; got != "db_1_duration_ms" {
		t.Fatalf("重新计时后的首个字段 = %q", got)
	}
}

func TestDurationScopeAllocatesOnFirstDownstream(t *testing.T) {
	ctx := NewDurationScope(t.Context())
	state := durationFromContext(ctx)
	durationFields(nil, state)
	if state.downstream != nil {
		t.Fatal("首次登记前不应分配下游记录空间")
	}
	AddDownstreamDurationAuto(ctx, "db", time.Millisecond)
	if len(state.downstream) != 1 {
		t.Fatal("首次登记应保存一条下游记录")
	}
}

func TestDurationFieldsKeepsRegistrationOrder(t *testing.T) {
	ctx := NewDurationScope(t.Context())
	state := durationFromContext(ctx)
	AddDownstreamDurationAuto(ctx, "db", time.Millisecond)
	AddDownstreamDurationAuto(ctx, "cache", time.Millisecond)
	first := durationFields(nil, state)
	if first[0].Key != "cache_2_duration_ms" || first[1].Key != "db_1_duration_ms" {
		t.Fatalf("同耗时应按名称排序: %v", first)
	}

	// 首次汇总的排序不能改变登记顺序。比较名称时不含后缀，db_1 应排在 db_10 前。
	for range 8 {
		AddDownstreamDurationAuto(ctx, "db", time.Millisecond)
	}
	second := durationFields(nil, state)
	want := []string{"cache_2", "db_1", "db_10", "db_3", "db_4", "db_5", "db_6", "db_7", "db_8", "db_9"}
	if len(second) != len(want)+2 {
		t.Fatalf("再次汇总字段数 = %d, want %d", len(second), len(want)+2)
	}
	for i, name := range want {
		if got := second[i].Key; got != name+"_duration_ms" {
			t.Errorf("再次汇总字段[%d] = %q, want %s_duration_ms", i, got, name)
		}
	}
}

func TestDurationFieldsSortsSignedDurations(t *testing.T) {
	ctx := NewDurationScope(t.Context())
	AddDownstreamDurationAuto(ctx, "db", time.Second)
	AddDownstreamDurationAuto(ctx, "cache_main", -time.Millisecond)
	AddDownstreamDurationAuto(ctx, "db", 0)
	fields := []Field{Str("route", "/orders")}
	got := durationFields(fields, durationFromContext(ctx))
	want := []Field{
		fields[0],
		Dur("cache_main_2_duration_ms", -time.Millisecond),
		Dur("db_3_duration_ms", 0),
		Dur("db_1_duration_ms", time.Second),
	}
	for i, field := range want {
		if got[i] != field {
			t.Errorf("字段[%d] = %v, want %v", i, got[i], field)
		}
	}
}

func TestDurationFieldsAllocations(t *testing.T) {
	ctx := NewDurationScope(t.Context())
	for i := range 100 {
		AddDownstreamDurationAuto(ctx, "db", time.Duration(100-i))
	}
	state := durationFromContext(ctx)
	var fields []Field
	allocs := testing.AllocsPerRun(100, func() {
		fields = durationFields(nil, state)
	})
	if got := fields[0].Key; got != "db_100_duration_ms" {
		t.Fatalf("三位数编号字段 = %q", got)
	}
	// 只分配结果切片和整批字段名，避免记录增多时逐条分配。
	if allocs > 2 {
		t.Fatalf("汇总 100 条下游记录分配了 %v 次，期望不超过 2 次", allocs)
	}
}

func TestNewDurationScopeIsolatesTiming(t *testing.T) {
	type valueKey struct{}
	parent, cancel := context.WithCancel(context.WithValue(context.Background(), valueKey{}, "kept"))
	defer cancel()
	parent = WithStart(parent)
	AddDownstreamDurationAuto(parent, "parent", time.Millisecond)
	child := NewDurationScope(parent)
	AddDownstreamDurationAuto(child, "child", time.Millisecond)
	// 普通派生和 WithStart 仍共享当前作用域,不能重置已有计时。
	AddDownstreamDurationAuto(WithStart(child), "nested", time.Millisecond)
	if child.Value(valueKey{}) != "kept" {
		t.Fatal("丢失父 context 值")
	}
	logger, output := newTestLogger(t, OptEncoder(DefaultJSONEncoder))
	old := Default()
	SetDefault(logger)
	defer SetDefault(old)
	for _, test := range []struct {
		ctx    context.Context
		want   []string
		absent []string
	}{
		{
			ctx:    parent,
			want:   []string{"parent_1_duration_ms"},
			absent: []string{"child_1_duration_ms", "nested_2_duration_ms"},
		},
		{
			ctx:    child,
			want:   []string{"child_1_duration_ms", "nested_2_duration_ms"},
			absent: []string{"parent_1_duration_ms"},
		},
	} {
		output.Reset()
		InfoDuration(test.ctx, "timing")
		var record map[string]any
		if err := json.Unmarshal(output.Bytes(), &record); err != nil {
			t.Fatal(err)
		}
		for _, key := range test.want {
			if _, ok := record[key]; !ok {
				t.Errorf("缺少 %s: %v", key, record)
			}
		}
		for _, key := range test.absent {
			if _, ok := record[key]; ok {
				t.Errorf("计时串作用域 %s: %v", key, record)
			}
		}
	}
	if durationFromContext(child).started.Before(durationFromContext(parent).started) || durationFromContext(child) == durationFromContext(parent) {
		t.Fatal("未创建独立计时起点")
	}
	cancel()
	if child.Err() != context.Canceled {
		t.Fatal("未继承取消")
	}
}
