package sdk

import (
	"context"
	"errors"
	"fmt"
)

// TeaOperationError 保留 SDK 错误，并校验 Tea 已解析为成功的响应。
func TeaOperationError(ctx context.Context, status int, err error) error {
	if err != nil {
		return WithContextError(ctx, err)
	}
	// Tea 可将重定向正文解析为正常结果。未获取 HTTP 状态时沿用 SDK 的判断。
	if status != 0 && status/100 != 2 {
		return fmt.Errorf("unexpected HTTP status %d", status)
	}
	return nil
}

// WithContextError 在 SDK 调用失败时补齐错误链中缺失的标准取消错误和自定义原因。
func WithContextError(ctx context.Context, err error) error {
	ctxErr := ctx.Err()
	if err == nil || ctxErr == nil {
		return err
	}
	if !errors.Is(err, ctxErr) {
		err = errors.Join(err, ctxErr)
	}
	if cause := context.Cause(ctx); !errors.Is(err, cause) {
		err = errors.Join(err, cause)
	}
	return err
}
