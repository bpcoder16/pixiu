// Package mysqlx 提供基于 GORM 的 MySQL 连接池、显式主从选择和统一查询日志。
//
// 启动时创建并复用 *Client。每次独立操作用当前请求的 context 获取会话，不跨请求复用查询会话。
// 全部主从端点共用 InitTimeout，默认 10 秒，仅在初始化时生效。建议为请求设置期限，按需配置驱动读写超时。
// 等待所有使用方结束后，独立客户端由创建者调用 Close，命名和默认客户端由应用统一调用 CloseAll。
//
// 示例中 order 是待写入的 Order，ID 为自增主键。
// 以下示例需导入 github.com/bpcoder16/pixiu/infra/mysqlx 和 gorm.io/gorm。
//
//	client, err := mysqlx.New(mysqlx.Config{
//	    Name: "orders",
//	    SessionTimeZone: "+08:00",
//	    LogSQL: true, // 允许普通查询以 Info 输出 SQL
//	    InterpolateSQL: false, // 保留占位符；设为 true 时输出展开参数后的 SQL
//	    Master: mysqlx.Endpoint{
//	        Host: "db.example.com",
//	        Port: 3306,
//	        Database: "orders",
//	        Username: dbUser,
//	        Password: dbPassword,
//	    },
//	    Slaves: []mysqlx.Endpoint{{
//	        Host: "db-read.example.com",
//	        Port: 3306,
//	        Database: "orders",
//	        Username: dbUser,
//	        Password: dbPassword,
//	    }},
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
//	if err := stack.Register(mysqlx.CloseAll); err != nil {
//	    return errors.Join(err, stack.Close())
//	}
//	_, err := mysqlx.NewNamed(cfg)
//	if err != nil {
//	    return errors.Join(err, stack.Close())
//	}
//	client := mysqlx.Named(cfg.Name)
//	_ = client
//	// 停止使用命名客户端的任务后，统一关闭连接池，最后关闭日志。
//	return stack.Close()
//
// 业务仓库决定是否执行自动迁移，模型只传给主库。事务和要求读己之写的查询使用
// MasterDB；其他可接受从库延迟的读取可使用 SlaveDB。GORM 的 Info、Warn、Error
// 诊断消息按对应级别记录，不要求包含 SQL。LogSQL 只控制普通查询日志，Debug() 不会绕过此开关。
// db.Scan 即使不输出日志也可能提前格式化 SQL，是否展开参数由 InterpolateSQL 决定。
// 使用 Row().Scan 时须检查其返回的错误，GORM Trace 无法记录后续的扫描错误。
// ctx 已调用 logit.WithStart 时，每次 GORM Trace 还会以 MySQL_<Name> 为前缀自动编号记录下游耗时，
// 供业务调用 logit.InfoDuration 汇总；未调用 WithStart 时跳过。
//
// 单个逻辑下游可显式初始化默认客户端，省去每次按名称查询。cfg 已由应用构造：
//
//	if _, err := mysqlx.NewDefault(cfg); err != nil {
//	    return err
//	}
//	return mysqlx.Default().MasterDB(ctx).Create(&order).Error
//
// 启动阶段由调用方串行调用 NewNamed 和 NewDefault，不并发初始化。
// Name 仍必填；Default() 与 Named(cfg.Name) 返回同一实例，New 和 NewNamed
// 不自动设置默认实例。重复默认初始化报错；失败可重试。未初始化或 CloseAll
// 开始后调用 Default 会 panic。应用停止查询后调用 CloseAll，默认与命名实例
// 统一关闭一次，日志最后关闭；默认实例不要单独登记 Close。
package mysqlx
