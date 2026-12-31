// Package postgresqlx 提供基于 GORM 的 PostgreSQL 连接池、显式主从选择和统一查询日志。
//
// 创建入口只接收 Config，客户端由应用通过 Close 或 CloseAll 显式关闭。
// InitTimeout 为全部主从端点共用的初始化超时，默认 10 秒；实际操作仍由请求 context 控制。
// 应用启动时创建客户端，查询时传入请求 context；以下示例需导入 context、
// github.com/bpcoder16/pixiu/infra/postgresqlx 和 gorm.io/gorm：
//
//	client, err := postgresqlx.New(postgresqlx.Config{
//	    Name: "orders",
//	    SessionTimeZone: "UTC",
//	    LogSQL: true,
//	    Master: postgresqlx.Endpoint{
//	        Host: "db.example.com",
//	        Database: "orders",
//	        Username: dbUser,
//	        Password: dbPassword,
//	        Charset: "UTF8",
//	        Location: "UTC",
//	        SSLMode: "verify-full",
//	    },
//	})
//	if err != nil {
//	    return err
//	}
//	defer client.Close() // 应用退出时在 logit.Close 前调用
//	if autoMigrate {
//	    if err := client.MasterDB(ctx).AutoMigrate(&Order{}); err != nil {
//	        return err
//	    }
//	}
//	if err := client.MasterDB(ctx).Transaction(func(tx *gorm.DB) error {
//	    return tx.Create(&order).Error
//	}); err != nil {
//	    return err
//	}
//	return client.SlaveDB(ctx).First(&order, id).Error
//
// MasterDB 和 SlaveDB 返回的会话使用包装后的 PostgreSQL 方言，以保留日志中的 SQL 占位符。
// 判断数据库类型请使用 db.Dialector.Name() == "postgres"。将 db.Dialector 直接断言为
// *postgres.Dialector 会失败。
//
// 在 MasterDB(ctx) 返回的 GORM 会话上分批写入模型切片，批大小须为正数。
//
//	return client.MasterDB(ctx).CreateInBatches(&orders, 500).Error
//
// 启用默认事务时，各批共用一个事务。失败后 RowsAffected 可能包含已回滚的行，
// 重试前应检查输入模型中已回填的 ID 和时间戳。
//
// 多个逻辑库可用 NewNamed 按 Config.Name 创建并登记；Named 按名称取得共享客户端。
// 使用 lifecycle 统一管理资源时，由应用先登记日志关闭函数，再登记 CloseAll；
// 名称不存在或 CloseAll 开始后调用 Named 会 panic，需在启动时确认名称并先停止任务。
// 以下示例还需导入 errors、github.com/bpcoder16/pixiu/lifecycle 和
// github.com/bpcoder16/pixiu/logit，logger 已由调用方创建：
//
//	var stack lifecycle.Stack
//	if err := stack.Register(func() error { return logit.Close(logger) }); err != nil {
//	    return err
//	}
//	if err := stack.Register(postgresqlx.CloseAll); err != nil {
//	    return errors.Join(err, stack.Close())
//	}
//	_, err := postgresqlx.NewNamed(cfg)
//	if err != nil {
//	    return errors.Join(err, stack.Close())
//	}
//	client := postgresqlx.Named(cfg.Name)
//	_ = client
//	// 停止使用命名客户端的任务后，统一关闭连接池，最后关闭日志。
//	return stack.Close()
//
// 业务仓库决定是否执行自动迁移，模型只传给主库。事务和要求读己之写的查询使用
// MasterDB；其他可接受从库延迟的读取可使用 SlaveDB。GORM 的 Info、Warn、Error
// 诊断消息按对应级别记录；LogSQL 只控制正常查询的 SQL 日志。
// Raw(...).Scan(...) 的插值由客户端 InterpolateSQL 控制；Session 更换 Logger 后，
// 日志仍由会话 Logger 接收，但其 ParameterizedQueries 不覆盖 Scan 的插值配置。
// 需要隐藏绑定参数时，在创建客户端时设置 InterpolateSQL=false；普通 Row/Rows 沿用会话过滤规则。
// Charset 固定为 UTF8；Location 默认 Asia/Shanghai，只解释无时区 timestamp，不改变 timestamptz。
// DisableStatementCache 禁用 pgx 自动命名预备语句缓存，改用 cache_describe 按数据库参数类型编码，
// 保留无时区 timestamp 的年月日时分秒及 timestamptz 的时刻；此开关不禁止显式 Prepare 或 GORM PrepareStmt。
// 类型描述未命中时多一次往返，后续复用描述；表结构或 search_path 变化可能使描述失效并导致查询报错，
// 模块不自动重试。代理须支持扩展查询协议的 Parse/Describe。
// 初始化错误保留网络、TLS 和证书配置的具体原因，服务端错误保留 SQLSTATE；
// 返回错误不携带完整连接 URI 或含凭据的驱动配置。
// ctx 已调用 logit.WithStart 时，每次 GORM Trace 以 PostgreSQL_<Name> 为前缀自动编号记录下游耗时，
// 供业务调用 logit.InfoDuration 汇总；直接调用底层 *sql.DB 不经过 Trace。
//
// 单个逻辑下游可显式初始化默认客户端，省去每次按名称查询。cfg 已由应用构造：
//
//	if _, err := postgresqlx.NewDefault(cfg); err != nil {
//	    return err
//	}
//	return postgresqlx.Default().MasterDB(ctx).Create(&order).Error
//
// 启动阶段由调用方串行调用 NewNamed 和 NewDefault，不并发初始化。
// Name 仍必填；Default() 与 Named(cfg.Name) 返回同一实例，New 和 NewNamed
// 不自动设置默认实例。重复默认初始化报错；失败可重试。未初始化或 CloseAll
// 开始后调用 Default 会 panic。应用停止查询后调用 CloseAll，默认与命名实例
// 统一关闭一次，日志最后关闭；默认实例不要单独登记 Close。
package postgresqlx
