// Package elasticsearchx 提供 Elasticsearch 7、8、9 共用的结果日志和基础操作。
// 版本适配包负责连接创建。
// v8/v9 使用官方 NewBase 和共用的 transport v8；启动验活只核对服务端主版本，
// 不保证所有旧次版本均兼容。
//
// Config 中只有 Name 和 Addresses 必填，其余字段均可省略。
// 认证参数按服务端要求选择：APIKey 与 Username/Password 不能同时设置，
// Password 非空时必须设置 Username。CACert 在需要信任额外 CA 时提供。
// 创建入口不接收外部 ctx；StartupTimeout 控制内部验活总期限，零值默认 5 秒。
// 验活 context 在创建返回时释放，后续操作仍使用各自传入的 ctx。
// Client.Close() 显式关闭并等待 SDK 收尾，不设置关闭期限；调用前先停止业务请求。
// 未设置的 DialTimeout 默认 5 秒，SlowThreshold 默认 200 毫秒；
// 连接池零值保留默认设置，其中每节点最多保留 10 条空闲连接，其余继承默认 Transport。
// 地址必须包含非空主机名；Transport 清除继承的 TLS 专用拨号器，统一执行拨号与证书验证。
// TLS 最低版本为 1.2，默认 Transport 已设置更严格的版本下限时保留它。
// 不启用 SDK 自动重试；Go HTTP Transport 自身仍遵循标准库的安全重发规则。
// v7 适配层包装 EOF 以规避 SDK 重试缺陷，调用方可用 errors.Is(err, io.EOF) 判断。
// 不启用节点发现；Close 后拒绝新的操作，在途操作应由应用先行停止。
// v8/v9 的 SDK 后台恢复任务由 Close 收尾；v7 没有对应关闭接口，
// 已安排的恢复定时器仍会触发，但仅更新连接状态，不主动发起探测请求。
// 请求结果日志默认关闭，OptLogRequests(true) 显式开启；OptLogDetails 默认关闭详情日志。
// 详情复用业务读取的正文，日志开关和级别过滤不影响响应读取和解析。
// 启动验活不输出请求结果日志或登记下游耗时，失败时仍返回错误。
// 需要解码的响应只接受一个完整 JSON 值及前后空白。读到 EOF 后用 encoding/json 解码，
// 读取失败时不采信已读结果。启动验活和业务请求的非 2xx 响应体上限为 64 KiB，超限返回错误。
// 业务请求的 2xx 响应会完整读入内存。调用方应设置请求期限，控制单篇文档大小、查询返回规模和 Bulk 批量。
// 使用已成功创建的客户端，传入有效索引名。Config.Name 会进入日志和耗时字段，宜使用稳定的实例名称。
//
// Search 返回扁平结果，Total 为 nil 表示未统计总数；非 nil 时 Relation 为 eq 表示
// 准确数量，gte 表示下限。
// 超时或分片失败时，Search 同时返回已有结果和 *PartialSearchError；
// 错误包含 TimedOut 和 FailedShards，可通过 errors.As 识别，再决定是否接受部分结果。
// 若同时发生 Body 关闭失败，结果仍保留，错误链包含两类错误；识别部分结果错误不代表没有其他错误。
// Count 无法携带分片状态，分片失败时返回零值及错误，避免接受部分计数。
// Search 拒绝非数组的 hits.hits；Get 要求成功响应含 found: true，存在的 _source 必须为对象。
// 文档存在但索引禁用 _source 时，Get 返回 (nil, nil)；文档 404 仍返回 ErrNotFound。
// Index 整篇写入，Update 仅更新已有文档并要求索引启用 _source，无变化也视为成功。
// Index、Update、Delete 均支持可写别名，要求显式文档 ID。
// 单文档操作和 Bulk 均不提供独立的 routing 参数，调用方须确保读写使用相同的路由。
// 写别名滚动到新索引后，更新或删除历史文档应指定文档实际所在的索引。
// Delete 返回 nil 只表示目标索引和路由下的文档已删除或不存在。
// 索引缺失、未确认的 404、更新文档缺失或版本冲突均保留 *HTTPError。
// 单文档写入仅副本失败时仍返回成功，不应据此重试；副本恢复由 ES 负责。
// 开启请求日志时记 Warn 和 failed_shards；Body 关闭等独立错误仍正常返回并记 Error。
// 未分配副本不算失败，ingest pipeline 丢弃文档产生的 noop 仍按成功处理。
// 使用 terminate_after 时可检查 TerminatedEarly，未返回标记时为 nil。
// 提前终止本身不产生 PartialSearchError，是否接受结果由调用方决定。
// Hits、Aggregations 和 Shards.Failures 保留原始 JSON，业务解析时应使用明确的字段类型
// 或 json.Decoder.UseNumber 保持整数精度。
// DecodeSources[T](result.Hits) 按命中顺序解码 _source，零命中返回非 nil 空切片；
// _source 缺失、null 或解码失败时返回错误且不保留部分结果。
// 一次解码整个命中数组，类型匹配和自定义解码行为遵循 encoding/json，不额外限制 source 类型。
// 缺失或 null 的 source 错误包含命中下标；解码失败直接保留原始错误链，不重新解析定位。
// 业务必填字段由调用方校验；此函数不处理 Search 的部分结果错误或命中元数据。
// CreateIndex 创建具体索引，返回的两个确认标记均须由调用方检查；未确认不能直接重试。
// 完整创建结果在 Body 关闭失败时仍保留。DeleteIndex 只删除具体索引并要求确认，
// 索引缺失仍返回 HTTPError。Analyze 使用索引上的命名分析器处理单段文本，返回 tokens 数组。
// 三者均拒绝通配符和索引列表。HTTPError 的 Reason、RootCause、CausedBy 可显式用于诊断，
// Error() 文本和概要日志仍只包含状态与类型。
//
// ValidateSynonyms 让 ES 用 standard → lowercase → synonym_graph 严格加载节点上的 Solr 词库。
// 调用方传入节点配置目录下的词库路径。临时索引和主分片均获确认时，Valid 为 true。
// 确认本次创建后，方法会使用独立超时清理索引，再向调用方返回结果。
// 清理失败时仍保留 Valid。若 MayExist 为 true，可按 Index 核查可能遗留的索引。
// 已关闭的客户端在发送创建请求前返回，Index 为空，MayExist 为 false。
//
//	result, err := client.ValidateSynonyms(ctx, elasticsearchx.SynonymValidationOptions{
//		SynonymsPath: "analysis/synonyms.txt",
//	})
//	if err != nil {
//		if result.MayExist {
//			return fmt.Errorf("核查临时索引 %s: %w", result.Index, err)
//		}
//		return err
//	}
//
// ReloadSearchAnalyzers 重载单个具体索引的搜索分析器，成功后仅清理 request cache。
// 调用前须将同义词文件更新到所有数据节点，过滤器设置 updateable: true 且仅用于搜索分析器。
// 两次请求共用 ctx，分别记录日志和耗时，不重试或回滚。
// reload 完整响应中存在成功节点时，即使分片或关闭失败也尽力清理缓存，并保留两阶段错误。
// 未取得有效响应或失败时没有成功节点则直接返回；清理前发现 ctx 已取消时停止，并合并取消错误。
// 返回的 ReloadSearchAnalyzersResult 保留 Shards、ReloadDetails 和 CacheShards；
// CacheShards 为 nil 表示没有有效的缓存清理响应。
// 分片失败、关闭失败或后续缓存清理失败时保留已经完整解析的结果，调用方仍须处理错误。
// nil 错误不保证存在可重载的分析器，应检查 ReloadDetails 中是否包含预期分析器。
// client 为已创建的客户端，products 为实际索引名（不使用别名或数据流）：
//
//	result, err := client.ReloadSearchAnalyzers(ctx, "products")
//	if err != nil {
//	    // 可检查已完成阶段的结果，诊断部分失败；不要将整个调用视为没有生效。
//	    return err
//	}
//	for _, detail := range result.ReloadDetails {
//	    _ = detail.Index
//	    _ = detail.ReloadedAnalyzers
//	    _ = detail.ReloadedNodeIDs
//	}
//	return nil
//
// 下例还需导入 errors、time、github.com/bpcoder16/pixiu/infra/elasticsearchx/v8：
//
//	client, err := v8.New(elasticsearchx.Config{
//	    Name:                "catalog",                                    // 必填：实例名称
//	    Addresses:           []string{"https://search.example.com:9200"},   // 必填：至少一个节点地址
//	    APIKey:              apiKey,                                       // 可选：按服务端要求配置认证
//	    CACert:              caPEM,                                        // 可选：额外信任的 PEM CA 证书
//	    MaxIdleConns:        100,                                          // 可选：所有节点合计的空闲连接上限
//	    MaxIdleConnsPerHost: 20,                                           // 可选：每节点空闲连接上限
//	    MaxConnsPerHost:     50,                                           // 可选：每节点总连接上限
//	    IdleConnTimeout:     90 * time.Second,                             // 可选：空闲连接保留时间
//	},
//	    elasticsearchx.OptLogRequests(true), // 可选：显式开启请求结果日志
//	    elasticsearchx.OptLogDetails(true), // 可选：记录请求体和响应详情
//	)
//	if err != nil {
//	    return err
//	}
//	defer client.Close() // 应用停止请求后、日志关闭前调用
//	result, err := client.Search(ctx, "products", queryDSL)
//	if err != nil {
//	    // 本例拒绝所有错误，包括超时或分片失败产生的 PartialSearchError。
//	    return err
//	}
//	if result.Total != nil {
//	    _ = result.Total.Value
//	    _ = result.Total.Relation
//	}
//	type productSource struct {
//	    ID int64 `json:"id"`
//	}
//	products, err := elasticsearchx.DecodeSources[productSource](result.Hits)
//	if err != nil {
//	    return err
//	}
//	for _, product := range products {
//	    _ = product.ID
//	}
//	_ = result.Aggregations
//	return nil
//
// Update 接收补丁本身，客户端自动包装为 doc，不提供脚本、自动插入或冲突重试。
// 文档和补丁应编码为 JSON 对象，不能传入带类型的 nil，调用完成前不要修改。
// 以下分别更新商品库存、删除指定商品，client 为已创建的客户端。
//
//	if err := client.Update(ctx, "products", "1", map[string]int{"stock": 0}); err != nil {
//	    return err
//	}
//	return client.Delete(ctx, "products", "2")
//
// Bulk 支持 index、create、update、delete，可在同一索引的一次请求内混用。
// 所有动作均通过构造函数创建并要求显式 ID；零值 BulkAction 不可用。
// NewBulkIndex 新增或整篇覆盖，NewBulkCreate 仅新增（ID 已存在时失败），
// NewBulkDelete 删除文档（文档已不存在也视为完成）。
// NewBulkUpdate 仅部分更新，文档不存在时失败；
// NewBulkUpsert 在文档存在时部分更新，不存在时插入同一份内容；
// NewBulkUpsertWithInitial 在文档存在时部分更新，不存在时插入独立的初始文档。
// BulkAction 的字段均为内部实现；三个 update 构造函数均编码为官方 update 动作。
// 构造函数只组装动作，必要参数在 Bulk 发送前校验；缺少初始文档不会退化为普通更新。
// index/delete 可调用 WithExternalVersion 设置外部版本，该方法返回动作副本，原动作不变；
// create/update 不接受外部版本。文档、补丁和初始文档应编码为 JSON 对象，不能传入带类型的 nil。
// 动作引用的文档不做深拷贝，Bulk 返回前不要修改批次及其中的文档。
// 例如，client 为已创建的客户端：
//
//	result, err := client.Bulk(ctx, "products", []elasticsearchx.BulkAction{
//	    elasticsearchx.NewBulkIndex("1", map[string]any{
//	        "name":  "新版商品",
//	        "stock": 10,
//	    }).WithExternalVersion(12, elasticsearchx.VersionExternalGTE),
//	    elasticsearchx.NewBulkCreate("2", map[string]any{
//	        "name":  "新商品",
//	        "stock": 5,
//	    }),
//	    elasticsearchx.NewBulkUpdate("1", map[string]any{"stock": 8}),
//	    elasticsearchx.NewBulkUpsert("4", map[string]any{
//	        "name":  "补货商品",
//	        "stock": 6,
//	    }),
//	    elasticsearchx.NewBulkUpsertWithInitial(
//	        "5",
//	        map[string]any{"stock": 3},
//	        map[string]any{
//	            "name":  "初始商品",
//	            "stock": 3,
//	        },
//	    ),
//	    elasticsearchx.NewBulkDelete("3"),
//	})
//	if err != nil {
//	    var bulkErr *elasticsearchx.BulkError
//	    if errors.As(err, &bulkErr) {
//	        // 部分失败仍保留成功数与按输入顺序排列的失败项，不应整批盲目重试。
//	        _ = result.Succeeded
//	        _ = result.Failures
//	    }
//	    return err
//	}
//	return nil
//
// Succeeded 表示成功完成的动作数，也包含 delete 返回 404 且无 error 的情况，不依赖 result 字段。
// 动作失败返回 BulkError，并保留 result.Failures；仅副本失败不影响成功数或返回错误。
// 每项必须按位置匹配唯一的非空已知动作，status 为 100～599，_shards.failed 不能为负。
// 逐项结果无效或与顶层 errors 矛盾时返回零值和响应错误，不能据此推断写入结果或整批重试。
// 日志仅在取得有效结果时记录 succeeded 和 failed。此后关闭响应体失败仍保留结果和统计。
// failure.Position 是原始批次中从 0 开始的下标，可通过 actions[failure.Position] 定位原动作。
// result.FailedShards 按成功动作累加副本失败数，不对物理分片去重，仅用于观测，不应据此重试。
// 开启请求日志时，副本异常记 Warn 和 failed_shards；若还有动作或关闭错误则仍记 Error。
// create 的重复 ID、update 的文档缺失，以及 delete 的索引缺失仍计为失败。
//
// 命名与默认实例由版本适配包创建，公共包负责查询和统一关闭：
// v7/v8/v9.NewNamed 按 Config.Name 登记，NewDefault 同时设置默认引用。
// elasticsearchx.Default() 与 elasticsearchx.Named(cfg.Name) 返回同一实例。
// 三个版本共用名称空间和一个默认实例；New 和 NewNamed 不设置默认引用。
// 名称重复或默认实例已存在时返回错误，初始化失败可重试；未知名称、默认未初始化
// 或 CloseAll 开始后查询会 panic。启动阶段须串行完成所有初始化后才开始业务，
// 运行期不再新增共享客户端，初始化不能与 CloseAll 并发，关闭后不得重新初始化。
//
// 以下样例结合 lifecycle 管理默认与命名客户端，另需导入 errors、logit、lifecycle、v8。
// ctx 是业务操作 context，logger 是已创建并通过 logit.SetDefault 设置的日志实例：
//
//	var stack lifecycle.Stack
//	// Stack 逆序关闭：日志最先登记，最后关闭。
//	if err := stack.Register(func() error {
//	    return logit.Close(logger)
//	}); err != nil {
//	    return err
//	}
//	if err := stack.Register(elasticsearchx.CloseAll); err != nil {
//	    return errors.Join(err, stack.Close())
//	}
//	_, err := v8.NewDefault(elasticsearchx.Config{
//	    Name:      "catalog", // 必填：默认实例也需提供名称
//	    Addresses: []string{"https://search.example.com:9200"}, // 必填
//	    APIKey:    apiKey, // 可选：按服务端要求配置
//	})
//	if err != nil {
//	    return errors.Join(err, stack.Close())
//	}
//	_, err = v8.NewNamed(elasticsearchx.Config{
//	    Name:      "audit",
//	    Addresses: []string{"https://audit-search.example.com:9200"},
//	    APIKey:    apiKey,
//	})
//	if err != nil {
//	    return errors.Join(err, stack.Close())
//	}
//	_, err = elasticsearchx.Default().Count(ctx, "products", queryDSL)
//	if err != nil {
//	    return errors.Join(err, stack.Close())
//	}
//	_, err = elasticsearchx.Named("audit").Count(ctx, "events", queryDSL)
//	if err != nil {
//	    return errors.Join(err, stack.Close())
//	}
//	// 应用退出前，先停止并等待所有使用客户端的任务，再关闭 Stack。
//	return stack.Close()
//
// 共享实例只登记一次 CloseAll，不再单独登记默认或命名实例的 Close。
// CloseAll 调用各实例的 Close，汇总关闭错误，重复调用复用首次结果。
// 独立 New 创建的实例不归 CloseAll 管理，仍需自行关闭 Client.Close()。
//
// OptLogRequests(true) 开启请求结果日志，OptLogRequests(false) 关闭结果及详情日志。
// 单独设置 OptLogDetails(true) 不会开启请求结果日志。
// 两个开关均开启时，响应关闭后按最终日志级别判断是否输出详情。
// 仅在输出详情时将已编码的请求体和已读取的响应体转为字符串。
// 详情仅增加 request_body、response_proto、response_body、response_status_text，
// 不记录 Header，正文不主动脱敏。读取失败时仅记录已读部分，超限的错误体仅记录前 64 KiB。
// Client 仅公开封装好的基础操作，不直接接入官方 esapi；
// 各操作在完成解析和 Body 关闭后，按最终结果统一输出一次日志。
// 成功以及 Get、Delete 确认文档不存在时通常记 Info，慢调用或副本失败记 Warn。
// 确认文档不存在时保留 status=404，Get 的 error_type 为 document_not_found，Delete 为空。
// 其他 HTTP 4xx（包括 Update 的文档缺失与版本冲突）记 Warn。HTTP 错误保留服务端类型，缺失时用 http_error。
// 网络、HTTP 5xx、解析、收尾、Bulk 逐项失败及 Search 部分结果错误记 Error。
// Bulk 逐项失败和 Search 部分结果错误分别标记为 bulk_error、partial_search_error。
// 传输错误标记为 transport_error，其余响应处理错误标记为 response_error。
// ctx 已调用 logit.WithStart 时，每次实际业务请求还记录 elasticsearch_<Name>_<序号>
// 下游耗时，独立于日志开关和级别过滤；业务可调用 logit.InfoDuration 汇总，
// 例如 Name 为 catalog 时输出 elasticsearch_catalog_1_duration_ms。
// 耗时包含请求执行、响应解析和 Body 关闭，不包含请求编码及日志写入。
// 本地参数错误、空 Bulk 和关闭后拒绝的操作不计时；耗时前缀在客户端创建时计算。
package elasticsearchx
