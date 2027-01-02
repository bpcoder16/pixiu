// Package natsx 提供实例式 NATS 连接、启动期消费注册、通用消息操作和 logit 结果日志。
// 操作结果成功写 Info，失败写 Error。
// Config.LoggerName 指定连接、异步错误及消费入口的命名 Logger，空值或未注册名称回退默认 Logger。
// Handler 及其下游沿用消息 ctx 时继承此路由；Publish、Request 及 JetStream 发布始终使用调用方 ctx。
// Publish、Request、PublishJetStream、PublishJetStreamAsync 在 ctx 启用 logit.WithStart 时登记请求级耗时，
// 字段为 NATS_<连接名>_<序号>_duration_ms；日志被过滤时仍登记，供 InfoDuration 等汇总。
// 耗时不包含日志构建或写入，消费回调不计入下游调用。
// 操作日志默认记录概要：保留操作、主题、耗时、错误、PubAck 和已有消费元数据。
// 有消息时记录 request_bytes，Request 收到响应时记录 response_bytes，均为正文字节数，不含 Header。
// 空正文记录 0；无消息或无响应时不生成对应大小字段。
// Config.LogDetails 显式设为 true 后，在概要基础上追加完整正文、Header 和正文编码，不截断或脱敏。
// 详情正文按 UTF-8 字符串输出，非 UTF-8 数据使用 Base64；默认概要路径不扫描或编码正文。
// 开关按实例固定，不改变连接状态、异步错误事件和原始错误文本；旧应用需要完整消息时须显式开启。
// Stream/Consumer 使用官方配置；JetStream 消费统一通过 RegisterJetStreamConsumers 注册并自动确认。
// 第一版原样记录错误文本并保留原始错误链，不脱敏其中可能包含的 URL、密码或 Token。
//
// Config.Namespace 可选，空字符串不添加前缀，非空仅允许小写英文字母和数字，在拨号前校验并固定。
// 四个发布/Request 入口和各 Register 入口都接受原始名称与主题；Default 工厂不添加前缀。
// 例如 namespace 为 test01v1 时，主题 orders.created 变为 test01v1.orders.created，Stream ORDERS 变为 TEST01V1_ORDERS。
// 仅 Stream 名称及引用中的 namespace 转大写，逻辑名称保留原样，仍可包含下划线。
// 注册的 Stream Name 和 Consumer Stream 添加大写 NAMESPACE_；Durable/非空 Name、Core Name/非空 Queue 添加原始 namespace_。
// Stream Subjects、Consumer FilterSubject/FilterSubjects、Core Subject 添加原始 namespace.，保留大小写和通配符。
// 空 queue 保持广播，空过滤条件保持整个 Stream；原始参数先校验，转换不修改调用方配置或主题切片。
// 其他 SDK 高级字段（如 Mirror、Sources、RePublish、SubjectTransform）原样传递，须自行填写实际值。
// 不猜测或去重已有前缀，客户端实例名、Handler 名称和 messageID 均不加 namespace 前缀。
// 回调、日志、PubAck 和异步 future 保留真实名称及主题；把回调主题重新传入发送入口会再次添加前缀。
// Request 回复使用 Msg.Respond/RespondMsg；回复 inbox、JetStream ACK 和管理协议主题保持原样。
// 原生 Conn()/JetStream() 不添加 namespace，直接操作时须使用完整名称和主题。
// 每个 Client 独立配置；修改 namespace 不迁移或删除旧 Stream/Durable。
// 升级前须改掉含大写字母或下划线的 namespace，核对同名流、主题和已有消费进度。
//
// Handler 注册表可独立于客户端使用，供应用按名称选择强类型处理函数：
//
//	func HandleTask(context.Context, jetstream.Msg) error {
//		return nil
//	}
//
//	func HandleBroadcast(context.Context, *nats.Msg) error {
//		return nil
//	}
//
//	var JetStreamHandlers = natsx.MustNewJetStreamHandlerRegistry(HandleTask)
//	var CoreHandlers = natsx.MustNewCoreHandlerRegistry(HandleBroadcast)
//
// 示例另需导入 context、nats.go 和 nats.go/jetstream。两个注册表零值可用，
// 包级具名函数默认保留原始大小写，闭包、方法值和泛型函数须用 MustRegister(handler, name) 显式命名。
// nil、非法名称及同类重名均 panic；两类名称空间独立，登记不读配置、建连或启动消费。
// Handlers 返回名称到函数的独立 map 快照，nil 或空注册表返回空清单；可交给配置装配，
// 或自行取出函数传入 DefaultJetStreamConsumer / DefaultCoreConsumer 等工厂。
// 登记与快照读取可并发，首次使用后不得复制；函数捕获的业务依赖仍由调用方管理。
// 注册表不改变 Client 的一次性注册和关闭语义；运行时通过强类型函数直接调用业务。
//
// 共享客户端可在启动阶段使用 NewDefault/NewNamed 创建，由 Default/Named 获取。
// 默认引用与同名实例相同；独立 New 不登记到注册表，仍由调用方显式关闭。
// 以下为共享客户端的发布样例（需导入 context 和 natsx）：
//
//	client, err := natsx.NewDefault(natsx.Config{
//		Name:      "events",
//		Namespace: "test1",
//		URLs:      []string{"nats://127.0.0.1:4222"},
//	})
//	if err != nil {
//		return err
//	}
//	defer natsx.CloseAll()
//	return client.Publish(context.Background(), "events.created", []byte("hello"))
//
// 上例默认只记录概要；需要完整消息时，在 Config 中设置 LogDetails: true。
//
// NewDefault/NewNamed 只在启动阶段串行调用，不能与 CloseAll 并发；失败不占用名称。
// 注册表先拒绝重复或关闭状态，连接参数统一由 New 校验。
// 未初始化、名称不存在或 CloseAll 开始后查询会 panic。CloseAll 只关闭已登记实例，
// 默认实例只关闭一次，并汇总错误；重复调用返回同一次结果。
// 统一停机先调用 StopConsumers，WaitConsumers(ctx) 等待已接收消息、Handler、ACK 和日志完成。
// 传入的 ctx 只控制本次等待。WaitConsumers 确认排空后取消消息处理上下文，再返回 nil。
// Core 注册日志在停收锁外写入，成功和失败日志都纳入实际排空；慢日志不阻塞停收和取消。
// 停收期间保留共享连接和发布/请求能力，不设独立消费排空期限；托管服务共享 30 秒。
// 排空超时调用 CancelConsumers，然后继续资源栈回收。StopConsumers 与 Close 复用同一次停收状态。
// CancelConsumers 可直接、重复或与 StopConsumers 并发调用，返回前封闭新注册并取消消息 context。
// 取消不等待登记锁或 SDK Drain。首次由取消触发停收时在后台执行，仍可通过 WaitConsumers 确认实际收尾。
// 显式 CancelConsumers 后 Close 不再等待未退出 Handler；断连引起的取消仍保留原有回调等待。
// 注册表不保证多实例关闭顺序，各实例使用独立的 CloseTimeout，不支持关闭期跨实例依赖。
//
// 应用启动时在依赖就绪后创建并持有客户端，依次调用 RegisterStreams（或 RegisterStreamRegistrations）、
// RegisterJetStreamConsumers 和 RegisterCoreConsumers；运行期间保持消费关系固定。
// 受管服务先通过 StopConsumers/WaitConsumers 排空，再由资源栈关闭客户端；独立 New 客户端也可直接 Close，使用已持有引用完成消费收尾。
// Close 拒绝新增注册，排空消费后拒绝新发布与请求，再等待异步发布结果并 drain 连接。
// 排空期间 handler ctx 保持有效，可以继续发布和完成 ACK；Close 不汇总单条发布错误。
// 连接意外永久关闭后停止接纳新的 Core 回调，Close 在整体期限内等待在途回调及其结果日志结束，
// 不依赖此时 SDK 可能缺失的订阅关闭状态通知；未完成的业务仍会触发 ErrCloseTimeout。
// 已建立连接意外断开后默认持续重连，心跳间隔默认 20 秒，重连发送缓冲默认 16 MiB；
// 调用方可通过 nats.MaxReconnects、nats.PingInterval、nats.ReconnectBufSize 等官方选项覆盖。
// 首次连接失败仍直接返回错误；重连成功后由官方客户端恢复原有订阅。
// DrainTimeout、CloseTimeout 的零值默认保持 10 秒、20 秒，由调用方通过 Config 按需设置。
// DrainTimeout 仅用于底层 NATS 连接 drain；直接 Close 时消费排空、异步确认等待和连接关闭共用 CloseTimeout。
// 已完成 WaitConsumers 的客户端不会再次排空原消费句柄；该方法的等待由外部服务预算管理。
// 关闭完成后的连接 LastError 仅对 ErrDrainTimeout、ErrTimeout 记录日志，不作为返回错误。
// 发起连接 Drain 失败及整体关闭超时仍返回错误。
// Config.JetStream 使用 JetStreamConfig，目前仅开放 PublishAsyncTimeout：
// 零值默认 5 秒，正值覆盖，负值在拨号前报错；仅限制默认 JetStream 上下文的异步发布确认等待。
// 确认超时通过 future.Err() 和 Pixiu 错误日志报告，不等于消息未写入服务端。
// 以下为仅发布消息的调用样例：
//
//	client, err := natsx.New(natsx.Config{
//	    Name: "orders",
//	    URLs: []string{"nats://127.0.0.1:4222"},
//	    Username: username,
//	    Password: password,
//	})
//	if err != nil {
//	    return err
//	}
//	defer client.Close()
//	ctx = logit.WithContextLogID(ctx) // 服务入口生成一次，后续发布直接复用 ctx
//	return client.Publish(ctx, "orders.created", payload)
//
// 上例需导入 github.com/bpcoder16/pixiu/infra/natsx 和 github.com/bpcoder16/pixiu/logit。
// Publish、Request、PublishJetStream 的 Header 均可省略或传入一个（可为 nil），多传返回参数错误；data 允许 nil。
// PublishJetStream 在 data 后要求非空 messageID，再接收可选 Header，不开放 jetstream.PublishOpt。
// 例如：ack, err := client.PublishJetStream(ctx, "orders.created", payload, eventID)。
// messageID 不自动生成，覆盖消息 Header 副本的 Nats-Msg-Id；同一事件重试时复用，不同事件使用不同 ID。
// 同步和异步发布都只检查 messageID 是否为空字符串。为保证去重，应使用无首尾空白且不含回车或换行的 ID。
// SDK 编码时会裁剪首尾空白并将内部回车、换行替换为空格，可能导致 ID 变空或不同 ID 发生冲突。
// 发布去重仅在同一 Stream 的去重窗口内生效，不代表消费者业务处理只执行一次。
// Publish、Request、PublishJetStream 从 meta 读取 logit.LogId，覆盖消息的 X-Log-Id；
// 缺失或为空时为消息 Header 生成新 ID，不回写调用方 context。
// 操作日志只使用 ctx 已有的 logID，不额外补写或覆盖；需关联时应在入口初始化。
// 出入站完全信任已有的非空 ID，不校验长度或字符，合法性由写入方保证。
// 多次发布需要关联时，应在入口初始化 ID。
// Core Publish/Request 调用期间 data 和 header 必须独占，不得被其他 goroutine 并发读取、修改或用于另一次发布。
// 这两个方法直接使用 data 和 header，不复制；header 为 nil 时内部创建，非 nil 时原地写入追踪 ID，失败也不回滚。
// JetStream 同步和异步发布均深拷贝 Header，仅在副本中写入追踪 ID 和消息 ID，不修改调用方 Header。
// 调用期间 Header 不得并发修改，可被其他发布调用只读共享；同步发布直接使用 data，调用期间 data 须独占。
// 出站追踪仅覆盖 X-Log-Id，其他大小写名称作为普通 Header 原样保留。
// 消费端精确读取 X-Log-Id（区分大小写），在独立日志作用域还原 ID，
// 可通过 logit.LogIDFromContext 读取。
// 服务器地址只能通过 Config.URLs 提供；选项中的 Url 非空或 Servers 长度非零时在拨号前报错。
// URLs 至少包含一个地址，每项必须非空且无首尾空白；不自动裁剪，非法值在拨号前报错。
// DisconnectedErrCB、DisconnectedCB、ReconnectedCB、ClosedCB、AsyncErrorCB 由 Pixiu 管理；
// 选项中任一字段非 nil 时在拨号前报错，不保留或串联用户连接回调。
// 应用可设置 Config.AsyncErrorHandler（nats.ErrHandler）接收权限拒绝、慢消费者等异步错误；
// 内部日志后同步调用，日志过滤不影响通知，订阅可能为 nil。回调不得阻塞、panic、调用 Close，
// 或关闭/排空连接及受管订阅；需要停机时向应用协调协程发信号。
// 该通知不改变注册返回值，也不自动重试；JetStream 拉取错误仍使用 ConsumeConfig.ErrorHandler。
// 取得 Conn() 后也不得覆盖这些回调；可通过原生 StatusChanged 观察连接状态。
// username、password 由应用读取配置后注入，允许空密码；只有密码而没有用户名时无效。
// Config 仅直接提供用户名/密码认证，两个字段均可不填。
// nats.UserInfo 及自定义选项设置固定用户名/密码会在连接前报错，应通过 Config 提供。
// 显式填写认证字段时，不能混用官方认证选项或 URL 内嵌凭据；TLS 选项仍可组合使用。
// 两个认证字段均为空时，支持 nats.UserInfoHandler 动态获取用户名/密码，
// 并继续支持 nats.Token、nats.UserCredentials 等其他认证选项
// 及 URL 认证；所有入口都未提供凭据时才不认证。配置凭据不裁剪空格；原始错误可能包含凭据。
//
// 启动阶段的边界由应用负责；模块不提供 Start，也不在运行期自动拒绝注册。
// Core 消费统一通过 RegisterCoreConsumers 注册，Queue 为空时广播，非空时同组竞争消费。
// Subscribers 仅在 Queue 非空时控制当前 Client 的同组订阅数，零值默认 1，负值无效；
// Queue 为空时忽略该数量，固定创建一个广播订阅。
// 单个订阅内串行处理，多个订阅间可并发且不保证处理顺序，handler 须支持并发调用。
// 全空白队列名无效；handler 返回 error，成功时返回 nil。
// 集中注册入口只应在启动阶段调用，不能从消息回调中追加注册。
// 注册返回前可能接收消息，handler 依赖的资源应预先就绪。
// New 不接收外部 ctx，注册入口的 ctx 仅约束准备阶段。消费注册只返回启动错误。
// 托管消费可单独排空，也可由 Client.Close 统一排空。
// 直接关闭、排空原生连接后，不保证封装层的优雅排空及在途回调等待。
// 每条消息获得独立日志作用域的 ctx。连接永久关闭或 Close 结束时也会取消消息处理上下文。
// 正常排空期间 ctx 保持有效，仍允许回调发布和请求。回调内不得调用 Close 或等待自身排空。
// Publish、Request、PublishJetStream 仍接收调用方 ctx，回调内可按需派生 WithTimeout。
// RegisterJetStreamConsumers 使用 Messages 迭代器和固定 worker；ConsumeConfig.Workers 零值默认 1，负值无效，
// MaxMessages 为零时等于有效 Workers 的两倍；不开放完整拉取选项。
// 托管消费不支持优先级组，PriorityGroups 须留空，PriorityPolicy 保持默认值。ValidateRegistrations 不检查此项。
// 拉取期限固定使用 jetstream.DefaultExpires（当前为 30 秒）。注册时校验声明及服务端有效配置：
// MaxRequestExpires 为零或不低于默认期限时允许，正值低于默认期限时在创建迭代器前报错。
// MaxRequestBatch 为零或不低于有效 MaxMessages 时允许，超限时在创建迭代器前报错，不自动缩小预取数量。
// 失败时按注册时取得的服务端 MaxDeliver 判断投递次数是否耗尽。运行期间须保持远端 MaxDeliver 和上述两项拉取限制不变。
// 其余拉取参数由 SDK 按默认规则设置。
// ConsumeConfig.ErrorHandler 在调度协程记录拉取错误后同步执行，不得阻塞、panic、调用 Close 或同步等待本次消费排空。
// 需要停机时，以非阻塞方式通知应用协调协程后返回。
// 心跳丢失后继续拉取，运行中意外关闭迭代器等终止错误会通知回调，主动停收导致的迭代结束正常收尾。
// 多 worker 不保证业务完成顺序，确认和重试由组件按 handler 的返回结果管理。
//
// 连接失败可用 errors.Is(err, natsx.ErrConnect) 判断，同时保留原始错误链，
// 可继续使用 errors.Is 和 errors.AsType 判断底层错误；网络超时不转换为 nats.ErrTimeout。
//
// 集中注册只在业务依赖就绪后调用，无需额外 Runtime 或 Start：
//
//	setupCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
//	defer cancel()
//	streamCfg := natsx.DefaultStreamConfig("TASKS", 1, "tasks.sms")
//	streamCfg.Retention = jetstream.WorkQueuePolicy
//	if err := client.RegisterStreams(setupCtx, streamCfg); err != nil {
//		return err
//	}
//	handler := func(ctx context.Context, msg jetstream.Msg) error {
//		return sendSMS(ctx, msg.Data())
//	}
//	consumer := natsx.DefaultJetStreamConsumer("TASKS", "send-sms", handler, "tasks.sms")
//	consumer.Consume.Workers = 4
//	return client.RegisterJetStreamConsumers(setupCtx, consumer)
//
// 上例的 client 已初始化且已安排 Close，sendSMS 是业务函数；还需导入 time 与官方 jetstream 包。
// 每个 Stream 需要独立选择策略时，使用以下入口替代上例的 RegisterStreams：
//
//	if err := client.RegisterStreamRegistrations(setupCtx,
//		natsx.StreamRegistration{
//			Mode:   natsx.StreamModeUpsert,
//			Config: natsx.DefaultStreamConfig("TASKS", 1, "tasks.sms"),
//		},
//		natsx.StreamRegistration{
//			Mode:   natsx.StreamModeExisting,
//			Config: jetstream.StreamConfig{Name: "EXTERNAL"},
//		},
//	); err != nil {
//		return err
//	}
//
// Mode 的 Go 零值及 create 使用 CreateStream，同配置复用；existing 仅查询一次 Stream Info。
// existing 只允许 Config.Name，要求 Stream 已存在且允许读取信息，不填充或比较远端配置。
// upsert 统一调用 CreateOrUpdateStream，按完整配置创建或更新同名流，Metadata 原样传递。
// 注册 Stream 时不预查远端 Subjects。使用 upsert 前须确认实际流名未被其他应用占用。
// 三种模式可混用，只影响 Stream；Consumer 的 Mode 独立配置。
// Consumer 的 Go 零值及 ConsumerModeCreate 使用 CreateConsumer，同配置复用、冲突报错；
// ConsumerModeUpsert 使用 CreateOrUpdateConsumer，创建或按完整配置更新，保留已有 Durable 的消费进度。
// 例如在上方消费声明注册前设置 consumer.Mode = natsx.ConsumerModeUpsert。
// Consumer 不支持 existing；未知模式在本批远端操作前拒绝，不可更新的字段交给服务端报错，不删除重建。
// DefaultStreamConfig 返回可直接修改的原生配置，replicas 原样写入副本数，复制传入的 subjects；校验由注册入口和 SDK 承担。
// 默认 LimitsPolicy、FileStorage、MaxBytes=-1（不设 Stream 容量上限，仍受账户及服务端配额限制）、MaxMsgSize=512 KiB、DiscardNew、MaxAge=90 天（约 3 个月）、Duplicates=2 分钟、NoAck=false，
// 其余字段沿用 SDK 默认。注册前可直接覆盖字段，例如 streamCfg.MaxBytes = 2 << 30。
// MaxMsgSize 限制 Header 与正文的总大小，须为组件追加的追踪 ID、消息 ID 等 Header 预留空间。
// LimitsPolicy 下 ACK 不释放容量；达到显式配置的容量上限时拒绝新消息，空间释放后可继续发布，MaxAge 到期也会删除未 ACK 的消息。
// 需要满额淘汰最老消息时，可在注册前设置 streamCfg.Discard = jetstream.DiscardOld。
// DefaultJetStreamConsumer 返回可修改的消费声明，默认 Mode=create、显式确认、AckWait=60s、MaxDeliver=5（含首次投递），
// 显式设置 MaxAckPending=1000，限制同一 Durable 下所有实例合计的未确认消息数。
// MaxRequestBatch 和 MaxRequestExpires 保留零值，不额外指定拉取批量或期限上限。
// BackOff 为空、RetryDelay 为零；可通过 consumer.Config 覆盖 AckWait、MaxDeliver、MaxAckPending 或设置 BackOff。
// handler 后可传入多个过滤主题，复制到 FilterSubjects，要求 NATS Server >= 2.10；不传主题时消费整个 Stream。
// 非空 namespace 绑定整条 Stream 需要读取 Stream Info，且全部主题都须属于该 namespace。
// 混合或历史混存主题、镜像、来源流和主题转换须显式过滤。已有普通 Stream 和 Durable 继续沿用原 ACK 进度。
// 构造函数不设置 FilterSubject；调用方后续设置该字段时须清空 FilterSubjects，两者不能同时使用。
// Workers 默认设为 1；MaxMessages 保留零值，注册时为有效 Workers 的两倍。
// 默认构造函数不校验参数；手写消费声明仍须显式配置确认超时。
// RegisterJetStreamConsumers 仅支持 Pull Consumer，Config.DeliverSubject 非空时在创建本批任何远端 Consumer 前报错。
// RegisterStreams 使用 SDK 创建语义：同配置复用、冲突返回错误，不更新或删除已有资源。
// RegisterStreams/RegisterStreamRegistrations 在远端操作前整批检查模式、名称、主题及名称唯一性。
// MaxAge 大于零时，最终配置的 Duplicates 不得超过 MaxAge；两者相等时允许注册。
// Subjects 列表允许省略或为空，保留原生默认主题及 Mirror 等用法；其余约束由 SDK/服务端处理。
// RegisterJetStreamConsumers 创建或更新资源前整批校验模式、本地参数及 (Stream, Durable) 唯一。
// Stream、Durable 必须非空且无首尾空白；过滤条件允许省略，已提供的主题元素须非空且无首尾空白。
// 配置装配方可先调用 ValidateRegistrations(streams, jetStreamConsumers, coreConsumers) 预检整批声明。
// 预检不访问远端或占用注册次数。资源存在性、配额及远端配置冲突在实际注册时检查。
// RegisterCoreConsumers 建立订阅前整批校验本地参数及 Name 唯一。
// Name、Subject 必须非空且无首尾空白；Queue 为空时广播，非空时不得有首尾空白。
// 已有使用旧默认 AckWait=5s 的 Durable，采用新默认值前须显式更新远端配置。
// Stream、JetStream Consumer、Core Consumer 三类分别计数，通过入口检查后每个 Client 各只允许注册一次；
// RegisterStreams 与 RegisterStreamRegistrations 共用 Stream 次数，两者不能混用。
// 须一次传入该类的全部配置，空清单或失败也不可重试，各 Client 互不影响。
// 消费参数校验和归一化统一在注册入口完成，内部 worker 和订阅函数不重复处理。
// 各 Register 入口仅在启动阶段串行调用，不与 Close 并发；入口检查初始状态，
// ctx 仅传给资源 RPC 和有 deadline 时的 Core Flush，由 SDK 处理取消和连接错误。
// 不额外检查 ctx.Err()；本地消费启动不受启动 ctx 取消限制，全部操作成功即返回 nil。
// 注册可能在返回前执行 handler；失败返回后须中止启动并 Close，不在同一客户端重试整批注册，
// 本地已执行工作和远端资源不回滚。
// 不同 Client 可共享同一 Durable 分摊消息，服务重启可复用其进度。
// 每个 Consumer 必须显式配置正值 AckWait 或非空 BackOff，至少一项；两者同时配置时 BackOff 优先。
// BackOff 各档时长必须大于零，MaxDeliver 为正数时档数不得超过 MaxDeliver，否则整批预检失败。
// 无论 RetryDelay 是否为正，都在准备本批远端 Consumer 前检查确认超时配置。
// 新注册入口默认一个 worker，handler 返回 nil 时 ACK，错误或 panic 且尚有投递次数时按 RetryDelay 决定重投方式；
// 失败且达到 MaxDeliver 后记录 exhausted，不 ACK/Term/主动 NAK，不自动删除或转入死信队列；
// MaxDeliver 包含首次投递，例如 3 表示最多投递 3 次。关闭取消后不再发起确认。
// handler 必须在返回前完成本条业务并支持配置的并发度，不得自行 ACK/NAK/Term 或调用 Close。
// RetryDelay 为正时发送指定延迟的 NAK；零值不主动确认，等待服务端按 BackOff 重投，
// 未配置 BackOff 时使用 AckWait；负值无效，非空 BackOff 与正值 RetryDelay 冲突，注册前报错。
// AckWait（或覆盖它的 BackOff）从消息投递时开始计时，应覆盖预取等待和业务处理时间，
// 不自动 InProgress，业务仍须幂等。
// 注册入口的 handler panic 被恢复并按业务失败处理。
// JetStream 和 Core 回调及其同步调用的函数不得调用 runtime.Goexit（包括测试中的 t.Fatal、t.FailNow）。
// 这会直接终止消费协程，可能导致消费停滞或排空超时。业务失败应返回 error。
// 操作结果日志仅在 Error 级别启用时读取原始错误文本。Error 方法 panic 时记录 <panic in Error()>，后续消息继续按原规则处理。
//
// Core 通过 RegisterCoreConsumers(setupCtx, CoreConsumer{...}) 集中注册：
// Name 必须非空且无首尾空白，同批名称按原值判重；不同 Name 可使用相同 Subject 和 Queue，不同 Client 可使用相同 Name。
// Queue 为空时广播，否则竞争消费；Handler 返回错误只记日志，不重投，使用 Msg.Respond 或 Msg.RespondMsg 显式应答。
// CoreHandler 仅在回调期间借用消息。异步处理前须复制所需数据，浅拷贝 nats.Msg 仍会共享 Data 和 Header。
// DefaultCoreConsumer(name, subject, handler) 构建广播声明，Subscribers 显式设为 1。
// DefaultCoreQueueConsumer(name, subject, queue, subscribers, handler) 构建同组声明，subscribers 原样写入，注册时零值默认 1。
// 两者只构建可修改的声明，不建立连接或校验参数；pending 保留零值以沿用 SDK 默认。
// 以下同时注册广播及四个同组订阅；handleBroadcast 和 handleQueue 是业务提供的 CoreHandler，后者须支持并发调用：
//
//	broadcast := natsx.DefaultCoreConsumer("event-listener", "events.created", handleBroadcast)
//	queue := natsx.DefaultCoreQueueConsumer("task-worker", "tasks.created", "task-workers", 4, handleQueue)
//	return client.RegisterCoreConsumers(context.Background(), broadcast, queue)
//
// setupCtx 可使用 context.Background()，全部注册后仅 Flush 一次；有 deadline 时使用 FlushWithContext，
// 无 deadline 时使用 SDK 默认 Flush（当前等待上限 10 秒），此时取消 ctx 不会中断正在执行的 Flush。
// 不另设整体注册期限；Flush 不保证逐个订阅授权成功。
// PendingMessages/PendingBytes 分别限制每个订阅的积压，为零沿用 SDK 默认，正值覆盖；
// 建立订阅后逐个设置，有默认限额窗口，总缓冲容量随订阅数增加。
// 两种注册的启动 ctx 均不传入长期 handler，生命周期、日志作用域和关闭顺序复用 Client。
//
// PublishJetStreamAsync 的参数与同步方法相同，要求非空 messageID，返回原生 PubAckFuture。
// 同一事件重试复用 ID，不同事件使用不同 ID；去重仍受同一 Stream 的服务端窗口限制。
// 异步方法复制 data/Header，不修改原始输入，调用返回后即可复用；不得修改 future.Msg()。
// 当前 SDK 默认每个 JetStream 上下文最多有 4000 条待确认的异步发布。满额时默认等待空位 200 毫秒，
// 超时直接返回 jetstream.ErrTooManyStalledMsgs。可用 client.JetStream().PublishAsyncPending() 观察待确认数。
// ctx 只用于提交前取消检查、日志与追踪，不中断空位等待，不取消已提交消息，也不控制后续确认等待。
// 先检查方法返回的提交 error，再检查 future.Ok()/Err()；异步错误同时记录日志。
// async_publish_error 从消息 Header 读取已有的非空 Nats-Msg-Id、X-Log-Id，
// 分别输出 message_id、logId，缺失时不生成替代 ID，使用 Config.LoggerName 指定的路由。
// 提交日志及耗时不表示持久化成功，PubAck 也不代表消费者业务完成。
// PublishAsyncTimeout 默认 5 秒，与消费者 AckWait 无关；确认超时不保证消息未写入。
// Close 排空消费后等待异步结果；全部完成不等于全部成功。
// 整体关闭超时时，清理默认发布者并以 jetstream.ErrJetStreamPublisherClosed 结束剩余 future；
// Close 自身仍返回 ErrCloseTimeout，发布者关闭错误不保证消息未写入服务端。
// 强关超时和清理产生的发布者关闭错误通过 Close 和 future 观察，不再同步追加错误日志。
package natsx
