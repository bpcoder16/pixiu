// Package clickhousex 提供基于 GORM 的 ClickHouse 多节点连接池和统一查询日志。
//
// 创建入口只接收 Config，客户端由应用通过 Close 或 CloseAll 显式关闭。
// 各节点共用 InitTimeout 初始化预算，默认 10 秒。业务操作应通过请求 context 设置期限。
// 应用启动时创建客户端，查询时传入请求 context；以下示例需导入
// github.com/ClickHouse/clickhouse-go/v2 和
// github.com/bpcoder16/pixiu/infra/clickhousex：
//
//	client, err := clickhousex.New(clickhousex.Config{
//	    Name: "analytics",
//	    LogSQL: true,
//	    Nodes: []clickhousex.Node{
//	        {Host: "clickhouse-01.example.com"},
//	        {Host: "clickhouse-02.example.com"},
//	    },
//	    Database: "analytics",
//	    Username: dbUser,
//	    Password: dbPassword,
//	    Settings: clickhouse.Settings{
//	        "session_timezone": "UTC",
//	    },
//	})
//	if err != nil {
//	    return err
//	}
//	defer client.Close() // 应用退出时在 logit.Close 前调用
//	return client.DB(ctx).Where("user_id = ?", id).Find(&events).Error
//
// 各节点应是可互换的读写入口，例如同一分片的副本或提供相同分布式表的节点。
// 一个客户端共用一个连接池。驱动新建连接时默认轮换起始节点，建连失败后可在剩余
// 时间内尝试其他地址。当前驱动在进程内共享建连序号，单个客户端不保证严格轮询。
// 连接池会复用连接，副本异步复制可能导致写后读取存在延迟。
// 建连后的 Ping 或 SQL 仍可能失败。模块不额外重试，但 database/sql 遇到坏连接时
// 可能重试事务外的 Exec 或查询。非幂等写入需考虑重复执行的风险。
//
// session_timezone 控制所有节点上查询使用的会话时区。
// 时间列需要固定时区时，应在表结构中声明 DateTime('UTC') 或 DateTime64(3, 'UTC')。
// 会话设置不保证 Go 返回值的 time.Time.Location 为 UTC。
// ClickHouse 没有 MySQL 式的连接字符集配置；文本建议使用 UTF-8。
// Go 驱动默认使用服务端或列声明的时区解码时间值。
//
// 多个逻辑库可用 NewNamed 按 Config.Name 创建并登记；Named 按名称取得共享客户端。
// 使用 lifecycle 统一管理资源时，由应用先登记日志关闭函数，再登记 CloseAll；
// 名称不存在或 CloseAll 开始后调用 Named 会 panic，需在启动时确认名称并先停止任务。
// 以下示例还需导入 errors、github.com/bpcoder16/pixiu/lifecycle 和
// github.com/bpcoder16/pixiu/logit，logger 与 cfg 已由调用方创建：
//
//	var stack lifecycle.Stack
//	if err := stack.Register(func() error {
//	    return logit.Close(logger)
//	}); err != nil {
//	    return err
//	}
//	if err := stack.Register(clickhousex.CloseAll); err != nil {
//	    return errors.Join(err, stack.Close())
//	}
//	if _, err := clickhousex.NewNamed(cfg); err != nil {
//	    return errors.Join(err, stack.Close())
//	}
//	client := clickhousex.Named(cfg.Name)
//	_ = client
//	// 停止使用命名客户端的任务后，统一关闭连接池，最后关闭日志。
//	return stack.Close()
//
// DryRun 下的 Create 返回 gorm.ErrDryRunModeUnsupported，不发送 INSERT。查询仍可使用 DryRun。
//
// Create 依赖默认事务的 Commit 发送批次，不要设置 SkipDefaultTransaction=true。
// 提交错误由 Create.Error 返回；此机制不提供 MySQL 式的多语句回滚保证。
//
// 单条或单批写入使用 client.DB(ctx).Create(&rows)。同一事务只能准备一个插入批次，
// 再次 Prepare 会报错且该事务无法提交。不要在同一事务内多次 Create，也不要使用
// GORM 的 CreateInBatches 或 Session.CreateBatchSize 拆批。Hook 可给当前行赋值，
// 应避免额外写入或自动保存关联。
// 跨批写入请使用 [Client.CreateInBatches]。以下示例还需导入 fmt，rows 为模型切片。
//
//	confirmed, err := client.CreateInBatches(ctx, rows, 1000)
//	if err != nil {
//	    return fmt.Errorf("ClickHouse 已确认 %d 行: %w", confirmed, err)
//	}
//
// 每批独立提交，遇到错误停止。confirmed 只统计已确认提交的输入行数。
// 超时、取消或传输中断后，重试前需核对出错批次是否已写入。
// 写入密集时优先使用默认的原生协议，HTTP 默认每批还要执行一次 DESCRIBE TABLE。
//
// LogSQL 只控制普通查询日志，Debug() 不会绕过此开关。慢查询、错误和诊断消息仍受级别过滤。
// db.Scan 即使不输出日志也可能提前格式化 SQL，InterpolateSQL 默认关闭以保留占位符。
// 使用 Row().Scan 时须检查 Scan 返回的错误，GORM Trace 无法记录随后才返回的错误。
// ctx 已调用 logit.WithStart 时，每次 GORM Trace 都以 ClickHouse_<Name> 为前缀
// 自动编号登记下游耗时，供 logit.InfoDuration 汇总。
//
// 单个逻辑下游可显式初始化默认客户端，省去每次按名称查询。cfg 已由应用构造：
//
//	if _, err := clickhousex.NewDefault(cfg); err != nil {
//	    return err
//	}
//	return clickhousex.Default().DB(ctx).Find(&events).Error
//
// 启动阶段由调用方串行调用 NewNamed 和 NewDefault，不并发初始化。
// Name 仍必填；Default() 与 Named(cfg.Name) 返回同一实例，New 和 NewNamed
// 不自动设置默认实例。重复默认初始化报错；失败可重试。未初始化或 CloseAll
// 开始后调用 Default 会 panic。应用停止查询后调用 CloseAll，默认与命名实例
// 统一关闭一次，日志最后关闭；默认实例不要单独登记 Close。
package clickhousex
