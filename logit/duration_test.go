package logit

import (
	"context"
	"encoding/json"
	"testing"
	"time"
)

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
