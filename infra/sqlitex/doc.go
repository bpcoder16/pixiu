// Package sqlitex 提供基于 GORM 的 SQLite 单库连接池和统一查询日志。
//
// 启动时用 Config 创建并复用 *Client。为业务请求设置合理的超时时间。
// 每次独立操作用当前请求的 ctx 获取会话，不跨请求复用查询链。
// 所有使用方结束后，独立实例由创建者调用 Close，命名和默认实例由应用统一调用 CloseAll。
//
// 以下示例需导入 github.com/bpcoder16/pixiu/infra/sqlitex 和 time。
//
//	foreignKeys := true
//	client, err := sqlitex.New(sqlitex.Config{
//	    Name:         "local",
//	    DSN:          "file:/var/lib/app/local.db",
//	    JournalMode:  sqlitex.JournalModeWAL,
//	    Synchronous:  sqlitex.SynchronousFull,
//	    BusyTimeout:  5 * time.Second,
//	    ForeignKeys:  &foreignKeys,
//	    LogSQL:       true,
//	})
//	if err != nil {
//	    return err
//	}
//	defer client.Close() // 应用退出时在 logit.Close 前调用
//	if autoMigrate {
//	    if err := client.DB(ctx).AutoMigrate(&LocalRecord{}); err != nil {
//	        return err
//	    }
//	}
//	return client.DB(ctx).Create(&record).Error
//
// 默认连接池最多打开一条连接。事务回调和 GORM Hook 内应使用传入的 tx。
// 使用 Rows() 时及时关闭结果集，遍历结束后检查 rows.Err()。单连接下，
// 持有结果集期间再从同一连接池申请连接会阻塞。
//
// 在 DB(ctx) 返回的 GORM 会话上分批写入模型切片，批大小须为正数。
// 每批的绑定参数总数不能超过 SQLite 单条 SQL 的参数上限。
//
//	return client.DB(ctx).CreateInBatches(&records, 500).Error
//
// 启用默认事务时，各批共用一个事务。失败后不能用 RowsAffected 推断已提交行数。
// 重试前应核实提交结果，检查输入模型中已回填的 ID 和时间戳。
//
// 多个逻辑库可用 NewNamed 按 Config.Name 登记，再用 Named 取得共享客户端。
// 使用 lifecycle 统一关闭时，应先登记日志关闭函数，再登记 CloseAll，使日志
// 最后关闭。以下示例还需导入 errors、github.com/bpcoder16/pixiu/lifecycle
// 和 github.com/bpcoder16/pixiu/logit；logger 已由调用方创建：
//
//	var stack lifecycle.Stack
//	if err := stack.Register(func() error {
//	    return logit.Close(logger)
//	}); err != nil {
//	    return err
//	}
//	if err := stack.Register(sqlitex.CloseAll); err != nil {
//	    return errors.Join(err, stack.Close())
//	}
//	_, err := sqlitex.NewNamed(cfg)
//	if err != nil {
//	    return errors.Join(err, stack.Close())
//	}
//	client := sqlitex.Named(cfg.Name)
//	_ = client
//	// 停止使用命名客户端的任务后统一关闭。
//	return stack.Close()
//
// 普通 DSN 在首个 ? 前须有文件名，不能仅含空白。
// file: URI 必须有文件名，解码后的路径不能含 NUL。
// 有效 DSN 不能含原始 NUL；mode、cache、vfs 的参数名和值解码后不能含 NUL，
// 包括截断后成为这些名称的参数。其他查询参数交给驱动处理；普通文件名中的 %00 不解码。
// file: URI 中 # 后是 fragment，连接参数应放在 # 前。URI 文件名中的井号写作 %23；普通文件路径可直接写 #。
// 普通 DSN 和 file: URI 中的 vfs=memdb 均受内存库连接数、连接回收及 WAL 限制。
// memdb 共享名称须以 / 或 \ 开头且不只有一个字符；URI 的 :memory: 或 mode=memory
// 优先采用原生内存模式，此时仍由 cache=shared 决定是否共享。
// JournalMode 和 Synchronous 的取值由驱动校验，支持大小写写法及同步级别的数字别名；
// BusyTimeout 以毫秒为单位，非零时覆盖 DSN。字段为零时，DSN 中 _timeout
// 优先于 _busy_timeout，同名参数取首值。空值采用驱动默认值，非空值须为
// 0～2147483647 的十进制整数，显式传入 0 可关闭锁等待。
// 内存库的最终日志模式为 WAL 时初始化失败。显式 JournalMode 优先；否则 DSN 中
// _journal 优先于 _journal_mode（含空值），同名参数取首值。
//
// 业务仓库负责创建目录、决定迁移时机及配置 SQLite 参数。常用的日志模式、
// 锁等待时间、同步级别和外键可用 Config 字段设置，其他驱动参数仍可写入 DSN。
// 等待写锁时，驱动可能在请求 context 到期后才返回 SQLITE_BUSY。请结合请求预算配置 BusyTimeout。
//
// LogSQL 只控制普通查询的 Info 日志，Debug() 不会绕过此开关。慢查询和错误日志仍受级别过滤。
// db.Scan 可能在日志过滤前格式化 SQL。InterpolateSQL 默认关闭，开启后即使 LogSQL=false，
// db.Scan 也可能展开绑定参数。使用 Row().Scan 时须检查 Scan 返回的错误，GORM Trace 已经结束。
// 调用 logit.WithStart 启用计时后，每次 GORM Trace 都会以 SQLite_<Name> 为前缀自动编号
// 记录下游耗时，供 logit.InfoDuration 汇总。关闭查询日志不影响计时。
//
// 内存库依赖物理连接存活。事务进行中取消或超时可能使 database/sql 自动回滚并
// 丢弃连接；最后一条连接关闭后，私有或共享内存库的表和已提交数据都会消失。
// 禁止定时回收不能避免这种情况，模块不额外持有保活连接；需要跨事务取消保留
// 数据时应使用文件库。
//
// 单个逻辑下游可显式初始化默认客户端，省去每次按名称查询。cfg 已由应用构造：
//
//	if _, err := sqlitex.NewDefault(cfg); err != nil {
//	    return err
//	}
//	return sqlitex.Default().DB(ctx).Create(&record).Error
//
// 启动阶段由调用方串行调用 NewNamed 和 NewDefault，不并发初始化。
// Name 仍必填；Default() 与 Named(cfg.Name) 返回同一实例，New 和 NewNamed
// 不自动设置默认实例。重复默认初始化报错；失败可重试。未初始化或 CloseAll
// 开始后调用 Default 会 panic。应用停止查询后调用 CloseAll，默认与命名实例
// 统一关闭一次，日志最后关闭；默认实例不要单独登记 Close。
package sqlitex
