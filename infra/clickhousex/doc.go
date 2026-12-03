// Package clickhousex 提供基于 GORM 的 ClickHouse 连接池、显式主从选择和统一查询日志。
//
// 创建入口只接收 Config，客户端由应用通过 Close 或 CloseAll 显式关闭。
// InitTimeout 为全部主从端点共用的初始化超时，默认 10 秒；实际操作仍由请求 context 控制。
// 应用启动时创建客户端，查询时传入请求 context；以下示例需导入
// github.com/ClickHouse/clickhouse-go/v2 和
// github.com/bpcoder16/pixiu/infra/clickhousex：
//
//	client, err := clickhousex.New(clickhousex.Config{
//	    Name: "analytics",
//	    LogSQL: true,
//	    Master: clickhousex.Endpoint{
//	        Host: "clickhouse.example.com",
//	        Port: 9000,
//	        Database: "analytics",
//	        Username: dbUser,
//	        Password: dbPassword,
//	        Settings: clickhouse.Settings{
//	            "session_timezone": "UTC",
//	        },
//	    },
//	})
//	if err != nil {
//	    return err
//	}
//	defer client.Close() // 应用退出时在 logit.Close 前调用
//	return client.SlaveDB(ctx).Where("user_id = ?", id).Find(&events).Error
//
// session_timezone 控制服务端查询使用的会话时区；多个端点需分别配置。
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
// 从库可接受延迟的查询使用 SlaveDB；写入及要求最新数据的查询使用 MasterDB。
// Create 依赖默认事务的 Commit 发送批次，不要设置 SkipDefaultTransaction=true。
// 提交错误由 Create.Error 返回；此机制不提供 MySQL 式的多语句回滚保证。
//
// 单条或单批写入使用 client.MasterDB(ctx).Create(&rows)。当前 ClickHouse 驱动在同一事务中
// 只保留最后一次 Prepare 的发送操作。直接用 GORM 的 CreateInBatches、Session.CreateBatchSize
// 拆批，或在同一事务内多次 Create，可能返回成功却只写入最后一批，也可能收到协议错误。
// 跨批写入请使用 [Client.CreateInBatches]。以下示例还需导入 fmt，rows 为模型切片。
//
//	confirmed, err := client.CreateInBatches(ctx, rows, 1000)
//	if err != nil {
//	    return fmt.Errorf("ClickHouse 已确认 %d 行: %w", confirmed, err)
//	}
//
// 每批独立提交，遇到错误停止。confirmed 只统计已确认提交的输入行数。
// 传输中断时，重试前需核对出错批次是否已写入。
//
// GORM 的 Info、Warn、Error 诊断消息按对应级别记录；慢查询和错误总会记录 SQL，
// InterpolateSQL 默认关闭，以保留占位符。ctx 已调用 logit.WithStart 时，每次
// GORM Trace 以 ClickHouse_<Name> 为前缀自动编号登记下游耗时，供 logit.InfoDuration 汇总。
//
// 单个逻辑下游可显式初始化默认客户端，省去每次按名称查询。cfg 已由应用构造：
//
//	if _, err := clickhousex.NewDefault(cfg); err != nil {
//	    return err
//	}
//	return clickhousex.Default().SlaveDB(ctx).Find(&events).Error
//
// 启动阶段由调用方串行调用 NewNamed 和 NewDefault，不并发初始化。
// Name 仍必填；Default() 与 Named(cfg.Name) 返回同一实例，New 和 NewNamed
// 不自动设置默认实例。重复默认初始化报错；失败可重试。未初始化或 CloseAll
// 开始后调用 Default 会 panic。应用停止查询后调用 CloseAll，默认与命名实例
// 统一关闭一次，日志最后关闭；默认实例不要单独登记 Close。
package clickhousex
