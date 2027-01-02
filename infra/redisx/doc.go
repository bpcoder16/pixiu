// Package redisx 管理单机 Redis 客户端的创建、验活、关闭和可配置的命令结果日志。
// 配置文件由应用解析；一个实例对应一个逻辑 Redis 目标。
//
// 前两个示例需导入 errors、time、github.com/redis/go-redis/v9、
// github.com/bpcoder16/pixiu/infra/redisx、github.com/bpcoder16/pixiu/lifecycle
// 和 github.com/bpcoder16/pixiu/logit；logger 由应用提供。
// 独立客户端使用 New 创建，每个客户端都单独登记 Close：
//
//	var stack lifecycle.Stack
//	if err := stack.Register(func() error {
//	    return logit.Close(logger)
//	}); err != nil {
//	    return err
//	}
//	client, err := redisx.New(redisx.Config{
//	    Name:        "cache",
//	    OmitLogArgs: true,
//	    Options: redis.Options{
//	        Addr:         "127.0.0.1:6379",
//	        MaxRetries:   -1,
//	        DialTimeout:  time.Second,
//	        ReadTimeout:  time.Second,
//	        WriteTimeout: time.Second,
//	    },
//	})
//	if err != nil {
//	    return errors.Join(err, stack.Close())
//	}
//	if err := stack.Register(client.Close); err != nil {
//	    return errors.Join(err, client.Close(), stack.Close())
//	}
//	// 业务处理期间使用 client.Client()；停止任务和订阅后统一关闭。
//	return stack.Close()
//
// 命名客户端使用 NewNamed 按 Config.Name 创建并登记，所有命名客户端只登记
// 一次 CloseAll。下例 cfg 和 sessionCfg 是应用已构造的两个 Config：
//
//	var stack lifecycle.Stack
//	if err := stack.Register(func() error {
//	    return logit.Close(logger)
//	}); err != nil {
//	    return err
//	}
//	if err := stack.Register(redisx.CloseAll); err != nil {
//	    return errors.Join(err, stack.Close())
//	}
//	_, err := redisx.NewNamed(cfg)
//	if err != nil {
//	    return errors.Join(err, stack.Close())
//	}
//	if _, err := redisx.NewNamed(sessionCfg); err != nil {
//	    return errors.Join(err, stack.Close())
//	}
//	client := redisx.Named(cfg.Name)
//	_ = client
//	// 业务处理期间使用 client.Client() 执行命令。
//	// 应用退出阶段，停止业务和订阅后：
//	return stack.Close()
//
// 单个逻辑下游可显式初始化默认客户端，省去每次按名称查询。cfg 和业务 ctx 由应用提供。
//
//	if _, err := redisx.NewDefault(cfg); err != nil {
//	    return err
//	}
//	return redisx.Default().Client().Ping(ctx).Err()
//
// # 客户端与连接的关闭责任
//
// Client 零值不可用。复用构造器返回的指针，不要复制 Client 值。
// 启动时串行调用 NewNamed 和 NewDefault，全部创建返回后再查询，运行期不再登记。
// 创建期间不得调用 CloseAll。
// Name 必填。只有 NewDefault 设置默认实例，Default() 与 Named(cfg.Name) 返回同一指针。
// 重复登记会报错，构造失败可重试。查询未登记的实例或在 CloseAll 开始后查询会 panic。
// 先登记日志关闭函数，再登记 Redis 关闭函数，确保日志最后关闭。停止任务和订阅后，
// 独立客户端逐个 Close，命名和默认客户端统一调用 CloseAll，不再单独关闭。
//
// Client() 返回底层客户端，支持全部命令、Pipeline、Lua 和 Pub/Sub。运行期不得修改配置或 Hook。
// 不要关闭底层客户端或 WithTimeout 返回的副本，两者共享连接池。调用方须关闭通过 Conn、
// EphemeralConn 或 Subscribe 等方法取得的连接或订阅句柄。普通 Conn 归还连接时可能保留
// 会话状态。临时执行 SELECT、AUTH 等命令时，优先用 EphemeralConn，关闭时会丢弃该连接。
//
// # 连接池、超时与重试
//
// Network 是传输方式，Addr 是连接地址。普通 TCP 连接只需设置 host:port 形式的
// Addr，Network 留空时驱动默认使用 tcp；从 Host、Port 组装时建议用 net.JoinHostPort
// 兼容 IPv6。Unix socket 连接应设置 Network: "unix" 和路径 Addr；TLS 连接仍使用
// TCP 地址，并设置 TLSConfig，不应将 Network 设为 "tls"。redisx 要求 Addr 非空。
//
// PoolSize 控制主池的常规并发借用数量，MaxActiveConns 只限制主池。估算总连接数时，
// 另计独立 Pipeline 池（默认容量 10）和 Pub/Sub 连接。PipelinePoolSize 为负时，
// Pipeline 使用主池，忽略 PipelineMinIdleConns。独立池启用时，两项均不得超过
// math.MaxInt32，PipelineMinIdleConns 为负表示不预留空闲连接。
//
// New、NewNamed 和 NewDefault 不接收外部 ctx。初始化 Ping 使用从 context.Background()
// 派生的 ctx，不另设总期限，失败时清理连接并返回错误。应保留合理的拨号、读写和池等待超时。
// 禁用读超时可能让握手或 Ping 无限期等待。需要快速失败时还应分别控制拨号和命令重试。
// DialerRetries 包含首次拨号，非正数取默认值 5，每轮只尝试一次须设为 1。
// MaxRetries 为 0 时默认额外重试 3 次，-1 仅禁用命令重试。非幂等操作应显式选择重试策略。
//
// 业务命令使用调用方的 ctx，需要限制等待时间时应设置截止时间。ReadTimeout 或 WriteTimeout
// 设为 -1 时关闭对应方向的驱动超时，仍可使用 ctx 的截止时间。设为 -2 时驱动跳过对应方向的
// socket deadline 设置。主动取消 ctx 不会关闭客户端，也不保证打断正在进行的 socket I/O，
// 取消后仍可能返回成功。
//
// # 命令日志与耗时统计
//
// 日志和计时覆盖普通命令及 Pipeline、TxPipeline 的实际执行，不包含 Pub/Sub 消息接收和回调。
// 驱动实验性功能的观测范围取决于驱动如何调用 Hook。
// SlowThreshold 为 0 时默认 200 毫秒，负数无效。BLPOP、BRPOP、阻塞式 XREAD 的正常等待
// 也可能触发慢日志，可为这类命令使用独立客户端并单独设置阈值。
// 默认只记录失败与慢调用；LogCommands 开启后正常命令也以 Info 输出。
// 未配置 logit 时，命令结果日志为空操作；go-redis 自有诊断沿用驱动配置，
// 仍可能写入 stderr，与 logit 初始化状态无关。
// 即使 LogCommands=false，慢调用和错误日志默认仍包含完整请求参数，例如 SET 的 key 和值。
// 生产环境中若参数可能含会话数据、凭据等敏感信息，建议显式设置 OmitLogArgs=true。
// 此时所有级别的命令结果日志均省略 args，Pipeline 和 TxPipeline 仍按顺序列出业务命令名并保留批量统计。
// 日志保留 error_type 分类，并以 error_code 输出白名单内的 Redis 错误码，
// 其他情况为空字符串。日志不包含命令返回值或原始错误文本。
//
// logit.WithStart、logit.NewRequestScope 和 logit.NewDurationScope 均可启用计时。
// 启用后每次业务命令或批量执行以 Redis_<Name> 为前缀自动编号登记一次耗时，
// 供 logit.InfoDuration 汇总，不受 LogCommands 和日志级别限制。长期任务复用同一计时作用域
// 会持续累积记录，可按批次使用 logit.NewDurationScope，或用 logit.WithoutDuration 关闭分支计时。
// 初始化 Ping 和连接握手命令不单独记录日志或耗时。
// CLIENT 仅过滤 SETNAME、SETINFO、MAINT_NOTIFICATIONS 握手子命令（不区分大小写）；
// LIST、UNBLOCK 等其他子命令正常参与单命令及批量日志和耗时登记。
package redisx
