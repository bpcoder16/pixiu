package sdk

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"testing"
)

func TestTeaOperationErrorKeepsCancellationChain(t *testing.T) {
	ctx, cancel := context.WithCancelCause(t.Context())
	cause := errors.New("调用方已停止")
	cancel(cause)
	// 读取错误响应正文时，SDK 可能只返回自定义原因，未包含 context.Canceled。
	sdkErr := fmt.Errorf("read response: %w", cause)
	err := TeaOperationError(ctx, http.StatusForbidden, sdkErr)
	if !errors.Is(err, sdkErr) || !errors.Is(err, cause) || !errors.Is(err, context.Canceled) {
		t.Fatalf("未同时保留 SDK 错误、取消原因和标准取消错误: %v", err)
	}
}
