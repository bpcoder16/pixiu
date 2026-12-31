// Package gormx 为 Repository 提供主从会话依赖 Sessions、单库会话依赖 SingleDBSessions 和通用查询辅助方法。
//
// 应用传入已有的会话获取函数；以下示例需导入标准库 context、
// github.com/bpcoder16/pixiu/infra/gormx 和 gorm.io/gorm：
//
//	func countUsers(ctx context.Context, masterDB, slaveDB func(context.Context) *gorm.DB) (int64, error) {
//	    sessions := gormx.NewSessions(masterDB, slaveDB)
//	    var count int64
//	    err := sessions.SlaveDB(ctx).Table("users").Count(&count).Error
//	    return count, err
//	}
//
// ClickHouse 或 SQLite 客户端读写共用一个入口，可用 client.DB 构造单库会话依赖。
//
//	sessions := gormx.NewSingleDBSessions(client.DB)
//	var count int64
//	err := sessions.DB(ctx).Table("events").Count(&count).Error
//
// 两种会话依赖通常在组装 Repository 时创建并长期共用，构造不调用获取函数或连接数据库。
// 获取函数必须非 nil、并发安全，每次返回绑定当前 Context、没有历史查询条件的可用会话。
// 两种构造函数对 nil 获取函数 panic，取会话时传入 nil Context 也会 panic。两种类型的零值均不可用。
// 每次操作都会调用对应获取函数，不缓存请求 Context 或 GORM 查询会话。
// 主从模式下，从库选择及回退由具体客户端负责。
// 写入和对一致性敏感的读取使用 MasterDB，可接受复制延迟的读取使用 SlaveDB。
// 默认逻辑库由业务项目决定；本包不提供全局默认值、连接池生命周期、CRUD 或隐式事务传播。
//
// # 按原文包含匹配
//
// WhereLikeContains(tx, queryKey, keyword) 为已有 GORM 查询追加 LIKE 包含条件，不执行查询。
// tx 须为非 nil 的 GORM 会话，数据库须支持 LIKE ... ESCAPE '!'。
// queryKey 须为代码指定的非空列名，可用表名或别名限定（如 records.title 或 r.title）。
// GORM 将列名作为标识符引用，不得直接使用外部输入或 SQL 表达式。
// keyword 使用参数绑定，内部将 !、%、_ 转义后在两侧添加 %。
// 空关键词原样返回 tx；非空关键词不清理空白，原有查询条件及 Context 继续保留。
// 以下示例中的 db 为已有 GORM 会话，records 为调用方的查询结果切片：
//
//	query := db.Table("records").Where("owner_id = ?", ownerID)
//	err := gormx.WhereLikeContains(query, "title", "100%_").Find(&records).Error
//
// 该查询匹配标题中包含字面文本 100%_ 的记录，% 和 _ 不作为调用方提供的通配符。
package gormx
