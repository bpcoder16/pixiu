// Package lrucache 提供有界 LRU 缓存，支持独立实例和命名共享实例，可设置实例默认 TTL 和单条目 TTL。
// 它位于基础功能层，使用 ttlcache v3。
//
// 应用启动时可创建独立实例并注入业务服务，也可按名称注册进程内共享实例。
// 以下示例需导入 time 和 github.com/bpcoder16/pixiu/infra/lrucache：
//
//	sourceCodes := map[string]string{"+86": "CN"}
//	_, err := lrucache.NewNamed("country-codes", lrucache.Config[string, string]{
//	    Capacity: 1_000,
//	    TTL:      24 * time.Hour,
//	    Loader: func(key string) (string, bool) {
//	        value, found := sourceCodes[key]
//	        return value, found
//	    },
//	})
//	if err != nil {
//	    return err
//	}
//	countryCodes, err := lrucache.Named[string, string]("country-codes")
//	if err != nil {
//	    return err
//	}
//	code, found := countryCodes.Get("+86")
//	_, _ = code, found
//
// New 仍可创建不注册的独立缓存。NewNamed 拒绝空名称；同名同类型重复注册返回首次实例，忽略后续配置。
// 同名不同类型返回错误；首次创建失败不占用名称，可用有效配置重试。
// Named 在名称不存在或键值类型不匹配时返回错误，不回退到其他实例。
// 命名实例在进程内持续存在；可在业务初始化时获取一次并保存指针。
//
// 缓存键须能安全比较且满足 key == key。请勿使用 NaN 或含 NaN 的复合键。
// 若键本身或其组成部分是接口，接口中的动态值也必须可比较。
// 容量按条目数计算，可变引用类型的并发安全和拷贝由调用方负责。
//
// Get、GetOrSet 和 GetOrSetFunc 命中时更新 LRU 顺序，默认不续期。
// 开启 RefreshTTLOnGet 后，命中正数 TTL 的条目会按该条目的 TTL 重新计时。
// GetOrSet 和 GetOrSetFunc 提供原子检查及写入，返回的 bool 表示检查时是否存在。
// 返回值在解锁后读取，并发 Set 时可能与 bool 不对应同一时刻。
// GetOrSetFunc 的回调不得为 nil。回调在实例锁内执行，须快速完成且不可调用同一实例的方法。
// 过期清理发生在回调之前。回调期间过期的条目仍占用容量，满载时插入新键可能淘汰仍有效的条目。
//
// 只有 Get 未命中时才会在锁外同步调用已配置的 Loader，并按实例默认 TTL 回填找到的值。
// Loader 须支持并发调用，同键未命中可能重复加载。请勿自行写入同一实例或对同一键递归调用 Get。
// 回源结果可能覆盖并发 Set 写入的值，也可能在 Delete 或 DeleteAll 后重新写入。
// Loader 不接收 context，也不返回错误。需要控制回源期限或区分错误时，由业务层自行协调。
//
// Stats 的 Hits 和 Misses 统计 Get、GetOrSet、GetOrSetFunc 与 GetAndDelete 的查找。
// Has 不更新 LRU 顺序或 TTL。Keys、Items 仅访问未过期条目。
// Range 和 RangeBackwards 暂不提供：底层 ttlcache v3.4.1 在 LRU 顺序变化时可能重复遍历且无法结束。
// 待上游修复并升级依赖、验证后再考虑恢复；无需顺序的遍历可使用 Keys 或 Items。
//
// SetWithTTL 的 0 表示该条目不过期。缓存不启动后台清理，写入前会同步清理过期条目。
// 大量条目集中到期时，清理会阻塞同一实例的其他读写。若业务允许，可为 TTL 加入小幅随机抖动。
// 低峰期或纯读期间可按需调用 DeleteExpired。
package lrucache
