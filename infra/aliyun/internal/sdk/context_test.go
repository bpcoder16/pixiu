package sdk

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"
)

func TestAppendContextError(t *testing.T) {
	original := errors.New("SDK error")
	if err := AppendContextError(t.Context(), original); err != original {
		t.Fatal("未取消时应原样返回错误")
	}
	cause := errors.New("caller stopped")
	ctx, cancel := context.WithCancelCause(t.Context())
	cancel(cause)
	if err := AppendContextError(ctx, nil); err != nil {
		t.Fatal("不应将已成功的操作改为失败")
	}
	for _, err := range []error{original, context.Canceled, cause} {
		got := AppendContextError(ctx, err)
		if !errors.Is(got, err) || !errors.Is(got, context.Canceled) || !errors.Is(got, cause) {
			t.Errorf("错误链不完整：%v", got)
		}
		if AppendContextError(ctx, got) != got {
			t.Error("完整错误链不应重复追加原因")
		}
	}
	expired, stop := context.WithTimeoutCause(t.Context(), -time.Second, cause)
	defer stop()
	got := AppendContextError(expired, original)
	if !errors.Is(got, original) || !errors.Is(got, context.DeadlineExceeded) || !errors.Is(got, cause) {
		t.Errorf("超时错误链不完整：%v", got)
	}
}

func TestAppendContextErrorDeduplicatesDeadline(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), -time.Second)
	defer cancel()
	err := fmt.Errorf("SDK: %w", context.DeadlineExceeded)
	if AppendContextError(ctx, err) != err {
		t.Error("SDK 已包含超时错误时不应重复追加")
	}
}
