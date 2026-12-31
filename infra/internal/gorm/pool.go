package gorm

import (
	"context"
	"database/sql"
	"errors"
	"net"
	"reflect"
	"time"

	gormlib "gorm.io/gorm"
	"gorm.io/gorm/logger"
)

// PoolConfig 是数据库模块共用的连接池配置；零值默认值由使用它的模块决定。
type PoolConfig struct {
	// MaxOpenConns 限制同时打开的连接数；零值使用模块默认值。
	MaxOpenConns int `mapstructure:"maxOpenConns"`
	// MaxIdleConns 限制保留的空闲连接数；零值使用模块默认值。
	MaxIdleConns int `mapstructure:"maxIdleConns"`
	// ConnMaxLifetime 限制连接可被复用的最长时间；零值使用模块默认值。
	ConnMaxLifetime time.Duration `mapstructure:"connMaxLifetime"`
	// ConnMaxIdleTime 限制连接的空闲时间；零值使用模块默认值。
	ConnMaxIdleTime time.Duration `mapstructure:"connMaxIdleTime"`
}

// NormalizePool 校验参数并应用模块默认值；默认空闲数不超过生效后的打开数。
// 调用方须保证 defaults 各项非负，且 defaults.MaxOpenConns 大于零。
func NormalizePool(pool, defaults PoolConfig) (PoolConfig, error) {
	if pool.MaxOpenConns < 0 || pool.MaxIdleConns < 0 || pool.ConnMaxLifetime < 0 || pool.ConnMaxIdleTime < 0 {
		return PoolConfig{}, errors.New("negative pool setting")
	}
	if pool.MaxOpenConns == 0 {
		pool.MaxOpenConns = defaults.MaxOpenConns
	}
	if pool.MaxIdleConns == 0 {
		pool.MaxIdleConns = min(defaults.MaxIdleConns, pool.MaxOpenConns)
	}
	if pool.MaxIdleConns > pool.MaxOpenConns {
		return PoolConfig{}, errors.New("max idle connections exceed max open connections")
	}
	if pool.ConnMaxLifetime == 0 {
		pool.ConnMaxLifetime = defaults.ConnMaxLifetime
	}
	if pool.ConnMaxIdleTime == 0 {
		pool.ConnMaxIdleTime = defaults.ConnMaxIdleTime
	}
	return pool, nil
}

// ConfigureAndPing 设置池参数并验活；验活失败时关闭连接池。
// ctx 和 pool 均须非 nil，cfg 须已按模块规则归一化。
// context 错误优先；网络超时且初始化期限已到时统一返回 context.DeadlineExceeded。
func ConfigureAndPing(ctx context.Context, pool *sql.DB, cfg PoolConfig) error {
	pool.SetMaxOpenConns(cfg.MaxOpenConns)
	pool.SetMaxIdleConns(cfg.MaxIdleConns)
	pool.SetConnMaxLifetime(cfg.ConnMaxLifetime)
	pool.SetConnMaxIdleTime(cfg.ConnMaxIdleTime)
	if err := pool.PingContext(ctx); err != nil {
		// 部分驱动将 Ping 取消转换为 ErrBadConn，优先保留初始化超时的原因。
		if ctxErr := ctx.Err(); ctxErr != nil {
			err = ctxErr
		} else if timeoutErr, ok := errors.AsType[net.Error](err); ok && timeoutErr.Timeout() {
			// socket deadline 可能先于 context 计时器生效，只归一化期限已到的网络超时。
			if deadline, ok := ctx.Deadline(); ok && !time.Now().Before(deadline) {
				err = context.DeadlineExceeded
			}
		}
		// 先确定验活错误，再清理，避免关闭耗时使独立网络超时被误判为初始化超时。
		_ = pool.Close()
		return err
	}
	return nil
}

// rowLogger 保留 GORM Scan 的 recorder，同时沿用客户端的参数过滤规则。
type rowLogger struct {
	logger.Interface
	filter gormlib.ParamsFilter
}

func (l rowLogger) ParamsFilter(ctx context.Context, sql string, params ...any) (string, []any) {
	return l.filter.ParamsFilter(ctx, sql, params...)
}

// Open 用已验活的连接池初始化 GORM；可选配置不能覆盖共享的 Logger 和禁用自动 Ping 约定。
// pool、dialector 和传入的各个 configure 回调均须非 nil。方言须使用该连接池。
// Open 返回错误时已关闭连接池，成功后由调用方负责关闭或交给 Cluster 管理。
func Open(pool *sql.DB, dialector gormlib.Dialector, diagnostic logger.Interface, configure ...func(*gormlib.Config)) (*gormlib.DB, error) {
	config := &gormlib.Config{}
	for _, apply := range configure {
		apply(config)
	}
	config.DisableAutomaticPing = true
	config.Logger = diagnostic
	db, err := gormlib.Open(dialector, config)
	if err == nil {
		if filter, ok := diagnostic.(gormlib.ParamsFilter); ok {
			err = db.Callback().Row().Before("gorm:row").Register("pixiu:row_params_filter", func(tx *gormlib.DB) {
				// recorder 类型未导出；仅适配 Scan，保留普通 Row/Rows 的会话 Logger。
				if reflect.TypeOf(tx.Logger) != reflect.TypeOf(&logger.Recorder) {
					return
				}
				// Scan 临时替换 Logger，绕过原有 ParamsFilter；复制配置以免影响并发会话。
				config := *tx.Config
				config.Logger = rowLogger{
					Interface: tx.Logger,
					filter:    filter,
				}
				tx.Config = &config
			})
		}
	}
	if err != nil {
		_ = pool.Close()
	}
	return db, err
}
