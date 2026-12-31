package clickhousex

import (
	"context"
	"errors"
	"slices"
)

// CreateInBatches 按输入顺序逐批执行 GORM Create，每批使用独立的默认事务。
// Hook 或关联保存若在同一事务内准备第二个批次，当前批失败，不计入 confirmed。
// batchSize 必须为正数。返回已确认提交的输入行数，遇到错误立即停止。
// 若服务端已写入但提交响应丢失，出错批次不计入确认数；调用方须核实后再决定是否重试。
func (c *Client) CreateInBatches[T any](ctx context.Context, rows []T, batchSize int) (int, error) {
	if ctx == nil || c == nil {
		return 0, errors.New("clickhousex: context and client are required")
	}
	if batchSize <= 0 {
		return 0, errors.New("clickhousex: batch size must be positive")
	}
	confirmed := 0
	for batch := range slices.Chunk(rows, batchSize) {
		if err := ctx.Err(); err != nil {
			return confirmed, err
		}
		if err := c.DB(ctx).Create(&batch).Error; err != nil {
			// GORM 可能在取消错误之后只包装回滚错误；两者都应能被调用方识别。
			if ctxErr := ctx.Err(); ctxErr != nil && !errors.Is(err, ctxErr) {
				err = errors.Join(err, ctxErr)
			}
			return confirmed, err
		}
		// ClickHouse 方言的 RowsAffected 不是提交确认数；只在本批 Commit 成功后计数。
		confirmed += len(batch)
	}
	return confirmed, nil
}
