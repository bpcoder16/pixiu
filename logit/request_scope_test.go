package logit

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

func TestNewRequestScopeIsolation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		type key struct{}
		parent, cancel := context.WithTimeout(context.WithValue(context.Background(), key{}, "keep"), time.Second)
		defer cancel()
		logger, output := newTestLogger(t)
		SetNamed(t.Name(), logger)
		defer namedLoggers.Delete(t.Name())
		parent = NewRequestScope(WithLoggerName(parent, t.Name()), "parent")
		AddField(parent, Str("stage", "parent"))
		AddDownstreamDurationAuto(parent, "db", time.Millisecond)
		time.Sleep(10 * time.Millisecond)

		ctx := NewRequestScope(parent, "child")
		deadline, ok := ctx.Deadline()
		wantDeadline, _ := parent.Deadline()
		if !ok || !deadline.Equal(wantDeadline) || ctx.Value(key{}) != "keep" {
			t.Fatal("未保留父级期限或上下文值")
		}
		if WithContext(ctx) != ctx || WithStart(ctx) != ctx {
			t.Fatal("重复初始化未复用请求作用域")
		}
		child, stop := context.WithCancel(ctx)
		defer stop()
		AddField(child, Str("stage", "child"))
		AddDownstreamDurationAuto(child, "cache", time.Millisecond)
		time.Sleep(3 * time.Millisecond)
		InfoDuration(ctx, "done")
		want := "logId=[child] stage=[child] cache_1_duration_ms=[1.000] self_duration_ms=[2.000] total_duration_ms=[3.000]"
		if got := output.String(); !strings.Contains(got, want) || strings.Contains(got, "parent") {
			t.Fatalf("请求字段、计时或命名路由异常: %q", got)
		}
		if got := strings.Join(collectCtxFieldValues(parent, InfoLevel), ","); got != "logId=parent,stage=parent" {
			t.Fatalf("父级字段被修改: %q", got)
		}
		cancel()
		if ctx.Err() != context.Canceled {
			t.Fatal("未继承父级取消")
		}
	})
}

func TestNewRequestScopeLogID(t *testing.T) {
	parent := NewRequestScope(t.Context(), "parent")
	ctx := NewRequestScope(parent)
	if got := collectCtxFields(ctx, InfoLevel); len(got) != 0 {
		t.Fatalf("省略 ID 时不应继承或生成字段: %v", got)
	}
	empty := NewRequestScope(parent, "")
	if got := strings.Join(collectCtxFieldValues(empty, InfoLevel), ","); got != "logId=" {
		t.Fatalf("显式空 ID 应保留在日志中: %q", got)
	}
	if _, ok := LogIDFromContext(empty); ok {
		t.Fatal("空 ID 不应参与传播")
	}
	ctx = NewRequestScope(parent, " first ")
	AddMeta(ctx, Str(LogId, "last"))
	if got := strings.Join(collectCtxFieldValues(ctx, InfoLevel), ","); got != "logId= first ,logId=last" {
		t.Fatalf("初始 ID 和后续追加的字段应原样保留: %q", got)
	}
	if id, ok := LogIDFromContext(ctx); !ok || id != "last" {
		t.Fatalf("传播 ID = %q, %v", id, ok)
	}
}

func TestNewRequestScopeDerivedScopes(t *testing.T) {
	ctx := NewRequestScope(t.Context(), "request")
	fields := NewContextScope(ctx)
	if _, ok := LogIDFromContext(fields); ok || durationFromContext(fields) != durationFromContext(ctx) {
		t.Fatal("NewContextScope 应仅重置日志字段")
	}
	timing := NewDurationScope(ctx)
	if id, ok := LogIDFromContext(timing); !ok || id != "request" || durationFromContext(timing) == durationFromContext(ctx) {
		t.Fatal("NewDurationScope 应仅重置计时")
	}
}

func TestNewRequestScopeFormat(t *testing.T) {
	ctx := NewRequestScope(t.Context(), "private")
	AddField(ctx, Str("token", "secret"))
	for _, format := range []string{"%v", "%+v", "%#v"} {
		if got := fmt.Sprintf(format, ctx); got != "logit.RequestScope" {
			t.Errorf("格式 %s 输出 %q", format, got)
		}
	}
}
