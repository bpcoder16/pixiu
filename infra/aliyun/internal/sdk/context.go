package sdk

import (
	"context"
	"errors"
)

// AppendContextError 在 SDK 调用失败且 ctx 已取消时，补齐错误链缺失的取消原因。
func AppendContextError(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	ctxErr := ctx.Err()
	if ctxErr == nil {
		return err
	}
	// 自定义原因可能已包装标准错误，先补充它再检查标准错误。
	if cause := context.Cause(ctx); !errors.Is(err, cause) {
		err = errors.Join(err, cause)
	}
	if !errors.Is(err, ctxErr) {
		err = errors.Join(err, ctxErr)
	}
	return err
}
