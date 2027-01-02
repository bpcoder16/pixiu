// Package postgresqlx 提供基于 GORM 的 PostgreSQL 连接池、显式主从选择和统一查询日志。
//
// 启动时用 Config 创建并复用 *Client。每次独立操作用当前请求的 ctx 获取会话，不跨请求复用查询链。
// 全部主从端点共用 InitTimeout，默认 10 秒。业务操作应通过请求 context 设置期限。
// 等待所有使用方结束后，独立客户端由创建者调用 Close，命名和默认客户端由应用统一调用 CloseAll。
//
// 示例中 order 是待写入的 Order，ID 为自增主键。
// 以下示例需导入 github.com/bpcoder16/pixiu/infra/postgresqlx 和 gorm.io/gorm。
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
//	var created Order
//	return client.MasterDB(ctx).First(&created, order.ID).Error
//
// 查询已有订单时，若能接受复制延迟，可使用从库。
//
//	var existing Order
//	return client.SlaveDB(ctx).First(&existing, "id = ?", id).Error
//
// MasterDB 和 SlaveDB 返回的会话使用包装后的 PostgreSQL 方言，以保留日志中的 SQL 占位符。
// 判断数据库类型请使用 db.Dialector.Name() == "postgres"。将 db.Dialector 直接断言为
// *postgres.Dialector 会失败。
//
// 在 MasterDB(ctx) 返回的会话上分批写入，批大小须为正数。
// 扩展查询协议下单条 SQL 最多绑定 65,535 个参数，选择批大小时应计入额外参数。
//
//	return client.MasterDB(ctx).CreateInBatches(&orders, 500).Error
//
// 启用默认事务时，各批共用一个事务。失败后不能用 RowsAffected 推断已提交行数。
// 重试前应核实提交结果，检查输入模型中已回填的 ID 和时间戳。
//
// 多个逻辑库可用 NewNamed 按 Config.Name 创建并登记；Named 按名称取得共享客户端。
// 使用 lifecycle 统一管理资源时，由应用先登记日志关闭函数，再登记 CloseAll；
// 名称不存在或 CloseAll 开始后调用 Named 会 panic，需在启动时确认名称并先停止任务。
// 以下示例还需导入 errors、github.com/bpcoder16/pixiu/lifecycle 和
// github.com/bpcoder16/pixiu/logit，logger 已由调用方创建：
//
//	var stack lifecycle.Stack
//	if err := stack.Register(func() error {
//	    return logit.Close(logger)
//	}); err != nil {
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
// 应用决定是否执行自动迁移。迁移、写入、事务和写后立即读取使用 MasterDB，事务内使用回调的 tx。
// Charset 固定为 UTF8。Location 默认 Asia/Shanghai，用于读取无时区 timestamp 标量，
// 不改变 timestamptz。SessionTimeZone 单独设置会话时区，留空时可能继承 PGTZ。
// DisableStatementCache 改用 cache_describe 缓存类型描述，代理须支持扩展查询协议的 Parse/Describe。
// 表结构或 search_path 变化可能使描述失效，模块不主动重试。显式 Prepare 和 GORM PrepareStmt 仍可用。
// 初始化错误保留网络、TLS 和证书配置的具体原因，服务端错误保留 SQLSTATE。
// 返回错误不携带完整连接 URI 或含凭据的驱动配置。
//
// LogSQL 只控制普通查询的 Info 日志，Debug() 不会绕过此开关。慢查询、错误和诊断消息仍受级别过滤。
// db.Scan 即使不输出日志也可能提前格式化 SQL。插值由客户端 InterpolateSQL 控制，默认保留占位符。
// 更换会话 Logger 后，Scan 日志由新 Logger 接收，其 ParameterizedQueries 不覆盖客户端的插值设置。
// 普通 Row/Rows 沿用会话过滤规则。使用 Row().Scan 时须检查 Scan 返回的错误，GORM Trace 已经结束。
// ctx 启用计时后，每次 GORM Trace 都会以 PostgreSQL_<Name> 为前缀自动编号登记下游耗时，
// 供 logit.InfoDuration 汇总。关闭查询日志不影响计时，直接调用底层 *sql.DB 不经过 Trace。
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
