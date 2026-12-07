package logit

import (
	"context"
	"strings"
	"testing"
)

func TestRequestScopeOptionalLogID(t *testing.T) {
	parent := NewRequestScope(t.Context(), "parent")
	for _, tc := range []struct {
		name       string
		ids        []string
		wantFields string
		wantID     string
	}{
		{"omitted", nil, "", ""},
		{"empty", []string{""}, "logId=", ""},
		{"provided", []string{"request"}, "logId=request", "request"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := NewRequestScope(parent, tc.ids...)
			if got := strings.Join(collectCtxFieldValues(ctx, InfoLevel), ","); got != tc.wantFields {
				t.Fatalf("初始字段 = %q，期望 %q", got, tc.wantFields)
			}
			id, ok := LogIDFromContext(ctx)
			if id != tc.wantID || ok != (tc.wantID != "") {
				t.Fatalf("传播 ID = %q, %v", id, ok)
			}
		})
	}

	id := NewLogID()
	ctx := NewRequestScope(parent, id)
	child := WithLoggerName(ctx, "child")
	AddMeta(child, Str("extra", "value"))
	if got, ok := LogIDFromContext(child); !ok || got != id {
		t.Fatalf("派生后 ID = %q, %v，期望 %q", got, ok, id)
	}
	AddMeta(child, Str(LogId, "last"))
	if got := strings.Join(collectCtxFieldValues(ctx, DebugLevel), ","); got != "logId="+id+",extra=value,logId=last" {
		t.Fatalf("追加 Meta 后的字段顺序错误: %q", got)
	}
	if got, _ := LogIDFromContext(ctx); got != "last" {
		t.Fatalf("追加的 ID 未生效: %q", got)
	}
	if got := strings.Join(collectCtxFieldValues(parent, InfoLevel), ","); got != "logId=parent" {
		t.Fatalf("父级字段被修改: %q", got)
	}
}

func TestLogIDFromContextUsesLastNonemptyMetaString(t *testing.T) {
	for _, ctx := range []context.Context{nil, context.Background(), WithContext(context.Background())} {
		if id, ok := LogIDFromContext(ctx); ok || id != "" {
			t.Fatalf("无 ID 的 context 返回 %q, %v", id, ok)
		}
	}
	ctx := WithContext(context.Background())
	AddField(ctx, Str(LogId, "ordinary"))
	if _, ok := LogIDFromContext(ctx); ok {
		t.Fatal("普通字段不应作为传播 ID")
	}
	AddMeta(ctx, Str(LogId, "first"), Str(LogId, "last"), Str(LogId, ""), Int(LogId, 42),
		Defer(LogId, func() Field {
			t.Error("读取传播 ID 不应执行惰性字段")
			return Str(LogId, "deferred")
		}))
	child, cancel := context.WithCancel(ctx)
	defer cancel()
	if id, ok := LogIDFromContext(child); !ok || id != "last" {
		t.Fatalf("派生 context 未读取最后一个非空字符串 meta: %q, %v", id, ok)
	}
	if _, ok := LogIDFromContext(NewContextScope(ctx)); ok {
		t.Fatal("独立日志作用域不应继承父级 ID")
	}
}
