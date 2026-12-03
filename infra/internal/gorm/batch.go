package gorm

import (
	"errors"

	gormlib "gorm.io/gorm"
)

// CreateInBatches 使用 GORM 的默认事务提交全部批次，适用于支持跨批事务的数据库。
func CreateInBatches[T any](db *gormlib.DB, rows []T, batchSize int) (int, error) {
	if batchSize <= 0 {
		return 0, errors.New("batch size must be positive")
	}
	if len(rows) == 0 {
		return 0, nil
	}
	if err := db.CreateInBatches(&rows, batchSize).Error; err != nil {
		// database/sql 先自动回滚时，GORM 可能只包装二次回滚的错误。
		if ctxErr := db.Statement.Context.Err(); ctxErr != nil && !errors.Is(err, ctxErr) {
			err = errors.Join(err, ctxErr)
		}
		// 回滚后 GORM 的 RowsAffected 仍可能包含前面批次的行数。
		return 0, err
	}
	return len(rows), nil
}
