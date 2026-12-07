package logit

import (
	"context"
	"encoding/json"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestNestedRequestScopesIsolateTiming(t *testing.T) {
	type valueKey struct{}
	parent, cancel := context.WithCancel(context.WithValue(context.Background(), valueKey{}, "kept"))
	defer cancel()
	parent = NewRequestScope(parent)
	AddDownstreamDurationAuto(parent, "parent", time.Millisecond)
	child := NewRequestScope(parent)
	AddDownstreamDurationAuto(child, "child", time.Millisecond)
	// 普通派生继续使用子请求的计时起点和编号。
	AddDownstreamDurationAuto(WithLoggerName(child, ""), "nested", time.Millisecond)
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

func TestRequestScopeLogIDAllocations(t *testing.T) {
	parent := context.Background()
	for _, tc := range []struct {
		name      string
		makeScope func() context.Context
		max       float64
	}{
		{"omitted", func() context.Context { return NewRequestScope(parent) }, 1},
		{"provided", func() context.Context { return NewRequestScope(parent, "request") }, 1},
		{"generated", func() context.Context { return NewRequestScope(parent, NewLogID()) }, 2},
		{"manual", func() context.Context {
			ctx := NewRequestScope(parent)
			AddMeta(ctx, Str(LogId, "request"))
			return ctx
		}, 1},
	} {
		if got := testing.AllocsPerRun(100, func() { tc.makeScope() }); got > tc.max {
			t.Errorf("%s 分配 %.0f 次，期望不超过 %.0f 次", tc.name, got, tc.max)
		}
	}
}

func TestDurationSnapshotIncludesWriterTime(t *testing.T) {
	state := &durationState{started: time.Now()}
	state.mu.Lock()
	ready := make(chan struct{})
	done := make(chan []Field)
	go func() {
		close(ready)
		done <- appendDurationFields(nil, nil, state)
	}()
	<-ready
	// 让汇总尝试获取读锁，再完成本次写入。无论调度顺序如何，快照都必须包含它。
	runtime.Gosched()
	elapsed := time.Since(state.started)
	state.downstream = append(state.downstream, downstreamDuration{prefix: "db", duration: elapsed})
	state.mu.Unlock()

	fields := <-done
	if len(fields) != 3 || fields[0] != Dur("db_1_duration_ms", elapsed) {
		t.Fatalf("快照缺少写入记录: %v", fields)
	}
	// 唯一下游与请求同时起计，排除并行下游合法的负自身耗时。
	if total := time.Duration(fields[2].num); total < elapsed {
		t.Fatalf("总耗时 %v 早于快照中已完成的调用 %v", total, elapsed)
	}
}

func TestDurationKeysAcrossDigitBoundaries(t *testing.T) {
	scope := NewRequestScope(t.Context())
	prefixes := []string{"db", "缓存_主库", "rpc_duration_ms"}
	const count = 1000
	for i := range count {
		AddDownstreamDurationAuto(scope, prefixes[i%len(prefixes)], time.Duration(count-i))
	}
	fields := appendDurationFields(nil, nil, durationFromContext(scope))
	if len(fields) != count+2 {
		t.Fatalf("汇总字段数 = %d", len(fields))
	}
	for i := range count {
		n := count - i
		key := fmt.Sprintf("%s_%d_duration_ms", prefixes[(n-1)%len(prefixes)], n)
		if fields[i] != Dur(key, time.Duration(i+1)) {
			t.Fatalf("第 %d 个字段 = %v，期望 %s", i, fields[i], key)
		}
	}
}

func TestDurationSnapshotOrder(t *testing.T) {
	ctx := NewRequestScope(context.Background())
	for range 10 {
		AddDownstreamDurationAuto(ctx, "db", time.Millisecond)
	}
	state := durationFromContext(ctx)
	first := appendDurationFields(nil, nil, state)
	// 同耗时时按原始名称排序。带后缀比较会将 db_10 排在 db_1 之前。
	if len(first) != 12 || first[0].Key != "db_1_duration_ms" || first[1].Key != "db_10_duration_ms" {
		t.Fatalf("相同耗时排序错误: %v", first)
	}
	AddDownstreamDurationAuto(ctx, "rpc", -time.Millisecond)
	second := appendDurationFields(nil, nil, state)
	if len(second) != 13 || second[0].Key != "rpc_11_duration_ms" || second[1].Key != first[0].Key {
		t.Fatalf("追加调用后编号或有符号耗时排序错误: %v", second)
	}
}

func TestWithoutDurationIsolatesMessages(t *testing.T) {
	parent, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	parent = NewRequestScope(parent, "stream")
	AddField(parent, Str("owner", "parent"))
	AddDownstreamDurationAuto(parent, "parent", time.Millisecond)
	stream := WithoutDuration(parent)
	AddDownstreamDurationAuto(stream, "ignored", time.Millisecond)
	if durationFromContext(stream) != nil || len(durationFromContext(parent).downstream) != 1 {
		t.Fatal("流继承或修改了父级耗时")
	}
	id, ok := LogIDFromContext(stream)
	if !ok || id != "stream" {
		t.Fatal("屏蔽计时后丢失流 LogID")
	}
	for _, name := range []string{"first", "second"} {
		msg := NewRequestScope(stream, id)
		AddField(msg, Str("owner", name))
		if got := strings.Join(collectCtxFieldValues(msg, InfoLevel), ","); got != "logId=stream,owner="+name {
			t.Fatalf("消息字段未隔离: %s", got)
		}
		AddDownstreamDurationAuto(msg, "db", time.Millisecond)
		fields := appendDurationFields(nil, nil, durationFromContext(msg))
		if len(fields) != 3 || fields[0].Key != "db_1_duration_ms" {
			t.Fatal("消息计时未隔离")
		}
		if id, _ := LogIDFromContext(msg); id != "stream" {
			t.Fatal("消息丢失 LogID")
		}
	}
	if got := strings.Join(collectCtxFieldValues(stream, InfoLevel), ","); got != "logId=stream,owner=parent" {
		t.Fatalf("消息字段污染流上下文: %s", got)
	}
	if durationFromContext(stream) != nil || len(durationFromContext(parent).downstream) != 1 {
		t.Fatal("消息计时污染流或父请求")
	}
	deadline, _ := parent.Deadline()
	if got, ok := stream.Deadline(); !ok || !got.Equal(deadline) {
		t.Fatal("流期限改变")
	}
	cancel()
	if stream.Err() != context.Canceled {
		t.Fatal("流未继承取消")
	}
}

func TestRequestScopeFormat(t *testing.T) {
	scope := NewRequestScope(t.Context())
	AddMeta(scope, Str(LogId, "private-id"))
	AddField(scope, Str("user", "private-user"))
	AddDebugField(scope, Str("token", "private-token"))
	AddDownstreamDurationAuto(scope, "private-db", time.Millisecond)

	for _, format := range []string{"%v", "%+v", "%#v", "%s", "%d"} {
		if got := fmt.Sprintf(format, scope); got != "logit.RequestScope" {
			t.Errorf("格式 %s 输出了请求内部状态: %q", format, got)
		}
	}
}

func TestRequestScopeFormatConcurrent(t *testing.T) {
	scope := NewRequestScope(t.Context())
	var wg sync.WaitGroup
	wg.Go(func() {
		for range 32 {
			AddMeta(scope, Str(LogId, "request"))
			AddField(scope, Str("user", "value"))
			AddDownstreamDurationAuto(scope, "db", time.Millisecond)
		}
	})
	for range 32 {
		if got := fmt.Sprintf("%v", scope); got != "logit.RequestScope" {
			t.Error("并发格式化暴露了请求内部状态")
			break
		}
	}
	wg.Wait()
}

func TestRequestScope(t *testing.T) {
	logger, output := newTestLogger(t, OptEncoder(DefaultJSONEncoder), OptCaller(true))
	name := t.Name()
	SetNamed(name, logger)
	defer namedLoggers.Delete(name)
	parent, cancel := context.WithTimeout(WithLoggerName(t.Context(), name), time.Minute)
	defer cancel()
	parent = NewRequestScope(parent)
	AddMeta(parent, Str(LogId, "parent"))
	AddField(parent, Str("outer", "parent"))
	AddDownstreamDurationAuto(parent, "parent", time.Second)
	scope := NewRequestScope(parent)
	if _, ok := LogIDFromContext(scope); ok {
		t.Fatal("继承了父级 LogID")
	}
	deadline, _ := parent.Deadline()
	if got, _ := scope.Deadline(); got != deadline || WithContext(scope) != scope {
		t.Fatal("期限或作用域未保留")
	}
	child, stop := context.WithCancel(scope)
	defer stop()
	AddMeta(child, Str(LogId, "request"), Str("extra", "kept"))
	AddField(child, Str("inner", "child"))
	AddDownstreamDurationAuto(child, "db", time.Millisecond)
	fields := []Field{Str("arg", "value"), Str("sentinel", "keep")}
	InfoDuration(scope, "request", fields[:1]...)
	if fields[1].Key != "sentinel" {
		t.Fatal("改写了调用方字段")
	}
	var record map[string]any
	if err := json.Unmarshal(output.Bytes(), &record); err != nil {
		t.Fatal(err)
	}
	if record[LogId] != "request" || record["extra"] != "kept" || record["inner"] != "child" || record["arg"] != "value" ||
		record["outer"] != nil || record["parent_1_duration_ms"] != nil {
		t.Fatalf("请求字段未隔离: %v", record)
	}
	if caller, _ := record["caller"].(string); !strings.Contains(caller, "duration_test.go:") {
		t.Fatalf("调用位置不正确: %q", caller)
	}
	if record["db_1_duration_ms"] != float64(1) || record["total_duration_ms"] == nil || record["self_duration_ms"] == nil {
		t.Fatalf("作用域错误: %v", record)
	}
	if id, _ := LogIDFromContext(parent); id != "parent" {
		t.Fatal("污染父级 LogID")
	}
	cancel()
	if child.Err() != context.Canceled {
		t.Fatal("取消未传递")
	}
}

func TestDownstreamRegistrationAllocations(t *testing.T) {
	// 只登记不汇总时，分配应仅来自作用域和记录切片扩容。
	parent := context.Background()
	got := testing.AllocsPerRun(100, func() {
		scope := NewRequestScope(parent)
		for range 20 {
			AddDownstreamDurationAuto(scope, "MySQL_main", time.Millisecond)
		}
	})
	if got > 7 {
		t.Fatalf("20 次登记分配 %.0f 次，期望不超过 7 次", got)
	}
}

func TestDurationPooledFieldOrder(t *testing.T) {
	logger, buf := newTestLogger(t, OptFilterKeys("db_1_duration_ms"))
	old := Default()
	SetDefault(logger.With(Str("id", "base")))
	defer SetDefault(old)
	scope := NewRequestScope(t.Context())
	AddMeta(scope, Str("id", "meta"))
	AddField(scope, Str("id", "ctx"))
	AddDownstreamDurationAuto(scope, "db", 2*time.Millisecond)
	AddDownstreamDurationAuto(scope, "rpc", time.Millisecond)
	InfoDuration(scope, "done", Defer("id", func() Field { return Str("id", "arg") }))
	want := "id=[base] id=[meta] id=[ctx] id=[arg] rpc_2_duration_ms=[1.000] db_1_duration_ms=[***] self_duration_ms="
	if !strings.Contains(buf.String(), want) {
		t.Fatalf("字段顺序或脱敏错误: %s", buf)
	}
	buf.Reset()
	Info(context.Background(), "next")
	if strings.Contains(buf.String(), "_duration_ms") {
		t.Fatalf("普通日志残留耗时字段: %s", buf)
	}
}

func TestDurationFilteredReservedField(t *testing.T) {
	logger, buf := newTestLogger(t, OptMinLevel(WarnLevel))
	old := Default()
	SetDefault(logger)
	defer SetDefault(old)
	scope := NewRequestScope(t.Context())
	expectReservedFieldPanic(t, func() { InfoDuration(scope, "bad", Str("msg", "reserved")) })
	expectReservedFieldPanic(t, func() { InfoDuration(WithoutDuration(scope), "bad", Str("level", "reserved")) })
	InfoDuration(scope, "filtered", Defer("lazy", func() Field {
		t.Fatal("过滤后仍执行了惰性字段")
		return Field{}
	}))
	if buf.Len() != 0 {
		t.Fatalf("过滤后仍输出日志: %s", buf)
	}
}
