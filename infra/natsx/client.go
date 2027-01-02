package natsx

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bpcoder16/pixiu/logit"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

var (
	ErrClosed       = errors.New("natsx: client closing")
	ErrCloseTimeout = errors.New("natsx: close timeout")
	ErrConnect      = errors.New("natsx: connect failed")
)

// Config 是实例式 NATS 连接配置；零超时使用模块默认值。
type Config struct {
	// Name 是连接名称，同时用于日志标识；不能为空或仅含空白。
	Name string
	// LoggerName 指定连接状态、异步错误和消费入口的命名 Logger；空值或未注册时使用默认 Logger。
	// 消费 Handler 及其下游继承消息 ctx；主动发布和 Request 的日志始终跟随调用方 ctx。
	LoggerName string
	// LogDetails 开启操作日志中的完整正文、Header 和正文编码；默认仅记录概要及正文字节数。
	// 详情不截断或脱敏，实例创建后固定；不影响连接状态、异步错误事件及原始错误文本。
	LogDetails bool
	// Namespace 是当前实例的业务资源前缀；空值不启用，非空仅接受小写英文字母和数字。
	// 仅 Stream 名称及引用使用大写 namespace，其他名称和 subject 保留大小写；初始化后固定。
	Namespace string
	// URLs 是服务器地址列表；至少提供一个地址，且每项非空、无首尾空白，不自动裁剪。
	URLs []string
	// Username 与 Password 配对，允许空密码；只有 Password 时无效。
	// 两者均为空时可通过官方选项使用动态用户名/密码或其他认证；显式配置时不可与认证选项或 URL 凭据混用。
	Username string
	// Password 是 Username 对应的密码；凭据原样传递，不裁剪空白。
	Password string
	// ConnectTimeout 是建立连接的超时；零值默认 5 秒。
	ConnectTimeout time.Duration
	// DrainTimeout 仅配置底层 NATS 连接的 drain 超时；零值默认 10 秒。
	// Client 的消费排空及其他关闭等待统一由 CloseTimeout 限制。
	DrainTimeout time.Duration
	// CloseTimeout 是整体关闭流程的超时；零值默认 20 秒，超时后强制关闭连接。
	CloseTimeout time.Duration
	// JetStream 配置基于当前连接创建的默认 JetStream 上下文。
	JetStream JetStreamConfig
	// AsyncErrorHandler 在内部日志后同步接收连接异步错误；日志过滤不影响通知，nil 时仅记录日志。
	// 订阅可能为 nil；回调不得阻塞、panic、调用 Client.Close，或关闭/排空连接及受管订阅。
	// JetStream 拉取错误使用 ConsumeConfig.ErrorHandler，异步 PubAck 结果通过 future 观察。
	AsyncErrorHandler nats.ErrHandler
}

// JetStreamConfig 是默认 JetStream 上下文的配置；不开放完整的 jetstream.JetStreamOpt。
type JetStreamConfig struct {
	// PublishAsyncTimeout 是异步发布等待服务端 PubAck 的超时；零值默认 5 秒，负值无效。
	// 仅影响默认上下文的异步发布，不影响同步发布或 Consumer 的 AckWait。
	PublishAsyncTimeout time.Duration
}

// Client 持有一个 NATS 连接、默认 JetStream 上下文及启动阶段登记的消费句柄。
type Client struct {
	// name 是连接名称，用于状态与操作日志标识。
	name string
	// 前缀在初始化时生成；仅 Stream 前缀转大写，不影响 SDK 的回复、确认和管理协议。
	streamPrefix  string
	namePrefix    string
	subjectPrefix string
	// durationPrefix 是出站调用登记请求级耗时的前缀，初始化后固定。
	durationPrefix string
	logDetails     bool
	// nc 是底层 NATS 连接，供 Core 操作与 JetStream 共用。
	nc *nats.Conn
	// js 是基于 nc 创建的默认 JetStream 上下文。
	js jetstream.JetStream
	// closeTimeout 限制整体关闭流程的等待时间。
	closeTimeout time.Duration
	// handlerCtx 是消息回调的生命周期上下文；临时断连和重连不取消它。
	handlerCtx context.Context
	// cancelHandlers 在初始化失败、连接永久关闭、消费排空或关闭流程结束时取消消息回调上下文。
	cancelHandlers context.CancelFunc
	// closedEvent 由 Pixiu 的连接关闭回调关闭，供 Close 等待。
	closedEvent chan struct{}
	// closing 标记消费排空或关闭流程已开始，阻止新增订阅与消费句柄。
	closing atomic.Bool
	// publishClosed 在 Close 排空消费后或关闭流程结束时置位，阻止新增发布与请求。
	publishClosed atomic.Bool
	// connClosing 仅在主动排空或关闭底层连接前置位，等待消费和 PubAck 时仍须报告断连。
	connClosing atomic.Bool
	// streamRegistrationStarted 保证每个 Client 仅尝试一次 Stream 注册，失败不重置。
	streamRegistrationStarted atomic.Bool
	// jetStreamRegistrationStarted 保证每个 Client 仅尝试一次 JetStream 消费注册，失败不重置。
	jetStreamRegistrationStarted atomic.Bool
	// coreRegistrationStarted 保证每个 Client 仅尝试一次 Core 消费注册，失败不重置。
	coreRegistrationStarted atomic.Bool
	// consumerMu 串行化 Core 和 JetStream 句柄的登记与关闭摘取，避免交错时遗漏。
	consumerMu       sync.Mutex
	consumerStop     sync.Once
	consumersDone    chan struct{}
	consumerCanceled chan struct{}
	consumerCancel   sync.Once
	closeOnce        sync.Once
	closeErr         error
	// coreSubscriptions 保存启动期登记的 Core 广播和 Queue 订阅，供 Close 排空并等待回调结束。
	coreSubscriptions []*nats.Subscription
	// coreHandlers 跟踪 Core 注册日志、已接纳回调及结果日志；Add 在 consumerMu 下检查生命周期后执行。
	coreHandlers sync.WaitGroup
	// jetStreamConsumers 保存启动期创建的 JetStream worker 消费句柄，供 Close 排空并等待全部 handler 结束。
	jetStreamConsumers []jetstream.ConsumeContext
}

// New 在应用启动阶段建立连接并创建默认 JetStream 上下文；TLS 和其他认证方式通过官方选项配置。
// 默认在意外断连后持续重连，心跳间隔为 20 秒，重连发送缓冲为 16 MiB。
// 可通过 nats.MaxReconnects、nats.PingInterval、nats.ReconnectBufSize 等选项覆盖。
// 服务器地址只能通过 Config.URLs 设置；Config 的 Name 和超时优先于同名 nats.Option 设置。
// 固定用户名/密码需使用 Config；未配置时可通过 nats.UserInfoHandler 动态获取。
// Config 认证字段非空时，拒绝混用官方认证选项或 URL 凭据；凭据原样传递。
// DisconnectedErrCB、DisconnectedCB、ReconnectedCB、ClosedCB、AsyncErrorCB 由 Pixiu 管理；
// 调用方选项设置上述任一非 nil 回调时，在拨号前返回错误。
func New(cfg Config, options ...nats.Option) (*Client, error) {
	if strings.TrimSpace(cfg.Name) == "" {
		return nil, errors.New("natsx: empty connection name")
	}
	if strings.IndexFunc(cfg.Namespace, func(r rune) bool {
		return !(r >= 'a' && r <= 'z' || r >= '0' && r <= '9')
	}) >= 0 {
		return nil, fmt.Errorf("natsx: namespace %q must contain only lowercase ASCII letters and digits", cfg.Namespace)
	}
	if len(cfg.URLs) == 0 {
		return nil, errors.New("natsx: no server URLs")
	}
	for _, serverURL := range cfg.URLs {
		trimmed := strings.TrimSpace(serverURL)
		if trimmed == "" {
			return nil, errors.New("natsx: empty server URL")
		}
		if trimmed != serverURL {
			return nil, errors.New("natsx: server URL must not have surrounding whitespace")
		}
	}
	if cfg.ConnectTimeout < 0 || cfg.DrainTimeout < 0 || cfg.CloseTimeout < 0 {
		return nil, errors.New("natsx: negative timeout")
	}
	if cfg.JetStream.PublishAsyncTimeout < 0 {
		return nil, errors.New("natsx: negative JetStream.PublishAsyncTimeout")
	}
	if cfg.Password != "" && cfg.Username == "" {
		return nil, errors.New("natsx: password requires username")
	}
	if cfg.ConnectTimeout == 0 {
		cfg.ConnectTimeout = 5 * time.Second
	}
	if cfg.DrainTimeout == 0 {
		cfg.DrainTimeout = 10 * time.Second
	}
	if cfg.CloseTimeout == 0 {
		cfg.CloseTimeout = 20 * time.Second
	}
	if cfg.JetStream.PublishAsyncTimeout == 0 {
		cfg.JetStream.PublishAsyncTimeout = 5 * time.Second
	}
	c := &Client{
		name:             cfg.Name,
		durationPrefix:   downstreamType + "_" + cfg.Name,
		logDetails:       cfg.LogDetails,
		closeTimeout:     cfg.CloseTimeout,
		closedEvent:      make(chan struct{}),
		consumersDone:    make(chan struct{}),
		consumerCanceled: make(chan struct{}),
	}
	if cfg.Namespace != "" {
		c.streamPrefix = strings.ToUpper(cfg.Namespace) + "_"
		c.namePrefix = cfg.Namespace + "_"
		c.subjectPrefix = cfg.Namespace + "."
	}
	opts := nats.GetDefaultOptions()
	// 常驻服务意外断连后持续重连；主动关闭及官方认证失败终止规则仍然有效。
	opts.MaxReconnect = -1
	// 缩短依赖心跳发现失活连接的等待时间，后续调用方选项可覆盖这些默认值。
	opts.PingInterval = 20 * time.Second
	// 每条连接重连时按需缓冲待发送消息，增加短暂断连的缓冲余量。
	opts.ReconnectBufSize = 16 * 1024 * 1024
	for _, option := range options {
		if option == nil {
			continue
		}
		if err := option(&opts); err != nil {
			return nil, fmt.Errorf("natsx: invalid connection option: %w", err)
		}
	}
	// 地址统一由 Config.URLs 提供，拒绝选项中的地址，避免调用方配置被静默覆盖。
	if opts.Url != "" || len(opts.Servers) > 0 {
		return nil, errors.New("natsx: server URL options are unsupported; use Config.URLs")
	}
	// RetryOnFailedConnect 默认 false；禁止首次连接失败后转入后台重试，
	// 保证 New 成功返回前已建立连接；建立连接后的自动重连不受此限制。
	if opts.RetryOnFailedConnect {
		return nil, errors.New("natsx: RetryOnFailedConnect is unsupported")
	}
	// NoCallbacksAfterClientClose 默认 false；启用后主动关闭连接不再触发连接关闭回调。
	// Close 依赖 ClosedCB 取消消息上下文并关闭 closedEvent；禁用会使关闭完成通知缺失，
	// 导致连接已关闭仍可能等待至超时，因此禁止启用。
	if opts.NoCallbacksAfterClientClose {
		return nil, errors.New("natsx: NoCallbacksAfterClientClose is unsupported")
	}
	// 连接日志及关闭通知由 Pixiu 统一管理，不接受或串联用户连接回调。
	if opts.DisconnectedErrCB != nil || opts.DisconnectedCB != nil ||
		opts.ReconnectedCB != nil || opts.ClosedCB != nil || opts.AsyncErrorCB != nil {
		return nil, errors.New("natsx: connection lifecycle and async error callbacks are managed by pixiu")
	}
	if opts.User != "" || opts.Password != "" {
		return nil, errors.New("natsx: username/password options are unsupported; use Config")
	}
	if cfg.Username != "" {
		// 动态用户名/密码回调与 Config 的固定凭据互斥，避免认证来源冲突。
		if opts.UserInfo != nil || opts.Token != "" || opts.TokenHandler != nil ||
			opts.UserJWT != nil || opts.Nkey != "" || opts.SignatureCB != nil {
			return nil, errors.New("natsx: config authentication conflicts with connection options")
		}
		// 官方客户端优先使用 URL 内嵌凭据；拒绝混用，避免显式配置被静默覆盖。
		for _, serverURL := range cfg.URLs {
			if !strings.Contains(serverURL, "://") {
				serverURL = "nats://" + serverURL
			}
			parsed, err := url.Parse(serverURL)
			if err != nil {
				return nil, fmt.Errorf("natsx: invalid server URL with config authentication: %w", err)
			}
			if parsed.User != nil {
				return nil, errors.New("natsx: config authentication conflicts with URL credentials")
			}
		}
		opts.User = cfg.Username
		opts.Password = cfg.Password
	}
	opts.Servers = append([]string(nil), cfg.URLs...)
	opts.Name = cfg.Name
	opts.Timeout = cfg.ConnectTimeout
	opts.DrainTimeout = cfg.DrainTimeout
	// 消息处理生命周期由 Client 管理，不绑定初始化调用方的请求或超时。
	c.handlerCtx, c.cancelHandlers = context.WithCancel(logit.WithLoggerName(context.Background(), cfg.LoggerName))
	// 五个连接回调字段均由 Pixiu 管理；用户自定义已在上方校验中拒绝。
	c.installCallbacks(&opts, cfg.AsyncErrorHandler)
	nc, err := opts.Connect()
	if err != nil {
		c.cancelHandlers()
		// 第一版原样记录并保留底层错误链，错误文本可能包含 URL 或认证凭据。
		c.logState(logit.ErrorLevel, "connect_failed", "", err)
		return nil, fmt.Errorf("%w: %q: %w", ErrConnect, cfg.Name, err)
	}
	c.nc = nc
	js, err := jetstream.New(nc,
		jetstream.WithPublishAsyncTimeout(cfg.JetStream.PublishAsyncTimeout),
		jetstream.WithPublishAsyncErrHandler(func(_ jetstream.JetStream, msg *nats.Msg, err error) {
			// 强关清理在 Close 的调用栈上逐条通知，结果已通过 future 交付。
			if err == jetstream.ErrJetStreamPublisherClosed && c.publishClosed.Load() {
				return
			}
			subject := ""
			var fields []logit.Field
			if msg != nil {
				subject = msg.Subject
				if id := msg.Header.Get(jetstream.MsgIDHeader); id != "" {
					fields = append(fields, logit.Str("message_id", id))
				}
				if id := msg.Header.Get(TraceHeader); id != "" {
					fields = append(fields, logit.Str(logit.LogId, id))
				}
			}
			c.logState(logit.ErrorLevel, "async_publish_error", subject, err, fields...)
		}),
	)
	if err != nil {
		// 初始化失败后的主动清理不应记录意外断连告警。
		c.cancelHandlers()
		c.connClosing.Store(true)
		nc.Close()
		return nil, fmt.Errorf("natsx: create JetStream context: %w", err)
	}
	c.js = js
	c.logState(logit.InfoLevel, "connected", "", nil)
	return c, nil
}

func (c *Client) installCallbacks(opts *nats.Options, asyncErrorHandler nats.ErrHandler) {
	// DisconnectedErrCB：当前连接断开时触发，如网络中断、服务端关闭或心跳超时；后续可能重连。
	// 主动关闭连接也可能触发此回调，单独停收消费时仍应记录意外断连。
	// 使用此回调后，旧版 DisconnectedCB 保持 nil。
	opts.DisconnectedErrCB = func(_ *nats.Conn, err error) {
		if !c.connClosing.Load() {
			c.logState(logit.WarnLevel, "disconnected", "", err)
		}
	}
	// ReconnectedCB：断连后成功重新连接服务器时触发；首次连接成功不走此回调。
	opts.ReconnectedCB = func(_ *nats.Conn) {
		c.logState(logit.InfoLevel, "reconnected", "", nil)
	}
	// ClosedCB：连接永久关闭、不再重连时触发，如主动 Close、Drain 完成或重连终止。
	// 在此取消消息处理上下文，并通过 closedEvent 通知关闭流程已完成。
	opts.ClosedCB = func(nc *nats.Conn) {
		// 连接永久关闭也应通知仍在执行的回调；临时断连和重连不取消。
		c.cancelHandlers()
		err := nc.LastError()
		c.logState(logit.InfoLevel, "closed", "", err)
		// 在发布完成通知前记录排空错误，使慢日志仍受 Close 的剩余期限约束。
		if errors.Is(err, nats.ErrDrainTimeout) || errors.Is(err, nats.ErrTimeout) {
			c.logState(logit.ErrorLevel, "close_error", "", err)
		}
		// 官方客户端对同一连接最多触发一次 ClosedCB；通知通道仅在此关闭。
		close(c.closedEvent)
	}
	// AsyncErrorCB：NATS 运行时异步错误通知，如慢消费者、发布/订阅权限不足或后台写入失败。
	// sub 可能为 nil；此回调不代表连接必然断开，JetStream 异步发布失败另由上方专用回调处理。
	opts.AsyncErrorCB = func(nc *nats.Conn, sub *nats.Subscription, err error) {
		subject := ""
		if sub != nil {
			subject = sub.Subject
		}
		c.logState(logit.ErrorLevel, "async_error", subject, err)
		if asyncErrorHandler != nil {
			asyncErrorHandler(nc, sub, err)
		}
	}
}

// Conn 返回原生连接；直接操作它不会添加 namespace 前缀，也不会获得封装层的追踪和结果日志。
// 不得通过原生 setter 或修改 Opts 覆盖 Pixiu 管理的连接回调；可通过 StatusChanged 观察连接状态。
// 退出时统一调用 Client.Close；自行关闭或排空原生连接后，不保证封装层的优雅关闭语义。
func (c *Client) Conn() *nats.Conn { return c.nc }

// JetStream 返回默认上下文；直接操作它须使用实际名称和主题，不添加 namespace 前缀或封装层结果日志。
func (c *Client) JetStream() jetstream.JetStream { return c.js }

// Close 统一排空启动阶段登记的订阅与消费，期间拒绝新增注册，允许回调继续发布与请求。
// 消费排空后停止发布，等待异步 PubAck，最后 drain 连接。
// 所有阶段共用 CloseTimeout 整体期限；DrainTimeout 仅用于底层连接 drain。
// 整体超时后清理默认异步发布者，未完成的 future 以 ErrJetStreamPublisherClosed 结束。
// 关闭完成或超时后取消消息处理 ctx；不强制终止未响应取消的业务函数。
// 调用方应先停生产者，最后关闭日志；不得在消费回调中调用 Close。
// 重复或并发调用复用同一次关闭结果。
// 调用方须保持托管订阅固定；自行 Unsubscribe/Drain 后，不保证排空及等待在途回调。
func (c *Client) Close() error {
	c.closeOnce.Do(func() { c.closeErr = c.close() })
	return c.closeErr
}

func (c *Client) close() error {
	// 各关闭阶段共用同一计时器，避免阶段切换时重置整体期限。
	timer := time.NewTimer(c.closeTimeout)
	defer timer.Stop()
	defer c.cancelHandlers()
	defer c.publishClosed.Store(true)
	// 同步封闭新注册，后台发起停收，避免等待登记锁或 SDK Drain 时错过超时和显式取消。
	if !c.closing.Swap(true) {
		go c.StopConsumers()
	}
	select {
	case <-c.consumersDone:
	case <-c.consumerCanceled:
		// 排空超时后的显式取消允许资源回收接管连接，不再等待未响应取消的 Handler。
		select {
		case <-c.consumersDone:
		default:
			return c.forceClose()
		}
	case <-timer.C:
		return c.forceClose()
	}
	c.publishClosed.Store(true)
	select {
	case <-c.js.PublishAsyncComplete():
	case <-timer.C:
		return c.forceClose()
	}
	if !c.nc.IsClosed() {
		c.connClosing.Store(true)
		if err := c.nc.Drain(); err != nil {
			c.nc.Close()
			return fmt.Errorf("natsx: drain: %w", err)
		}
	}
	select {
	case <-c.closedEvent:
	case <-timer.C:
		return c.forceClose()
	}
	return nil
}

// StopConsumers 封闭消费注册，停止 Core 接收与 JetStream 拉取，异步排空已接收的消息。
// 保留连接、发布和请求能力；可与资源 Close 并发，二者复用同一次消费停收。
func (c *Client) StopConsumers() {
	c.consumerStop.Do(func() {
		c.closing.Store(true)
		c.consumerMu.Lock()
		core := c.coreSubscriptions
		pull := c.jetStreamConsumers
		c.coreSubscriptions = nil
		c.jetStreamConsumers = nil
		c.consumerMu.Unlock()
		for _, sub := range core {
			_ = sub.Drain()
		}
		for _, consumer := range pull {
			consumer.Drain()
		}
		go func() {
			for _, sub := range core {
				select {
				case <-sub.StatusChanged(nats.SubscriptionClosed):
				case <-c.closedEvent:
				}
			}
			// 连接关闭会封闭消息 context；与注册及回调的 Add 交接后才能安全 Wait。
			c.consumerMu.Lock()
			c.consumerMu.Unlock()
			c.coreHandlers.Wait()
			for _, consumer := range pull {
				<-consumer.Closed()
			}
			close(c.consumersDone)
		}()
	})
}

// WaitConsumers 等待托管消费回调、消息确认和日志（含 Core 注册日志）完成。
// 本方法不发起停收，须先调用 [Client.StopConsumers] 或 [Client.CancelConsumers]。
// ctx 必须非 nil，仅控制本次等待。返回 ctx.Err() 时不主动取消在途业务，可再次等待。
// 排空后先取消消息处理上下文，再返回 nil。本方法不关闭共享连接。
func (c *Client) WaitConsumers(ctx context.Context) error {
	if ctx == nil {
		return errors.New("natsx: nil wait context")
	}
	select {
	case <-c.consumersDone:
		c.cancelHandlers()
		return nil
	default:
	}
	select {
	case <-c.consumersDone:
		c.cancelHandlers()
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// CancelConsumers 封闭新注册并通知在途消费取消，不等待 StopConsumers 返回，不关闭共享连接。
// Close 随后可关闭连接，不再等待无限运行的回调。
func (c *Client) CancelConsumers() {
	c.consumerCancel.Do(func() {
		stopping := c.closing.Swap(true)
		c.cancelHandlers()
		close(c.consumerCanceled)
		// 停收可能在等待登记锁或 SDK Drain，不能阻塞管理器取消其他服务。
		if !stopping {
			go c.StopConsumers()
		}
	})
}

func (c *Client) forceClose() error {
	c.publishClosed.Store(true)
	c.connClosing.Store(true)
	c.nc.Close()
	// 关闭连接不会立即结束 SDK 的待确认 future，显式清理，避免继续等待原有确认超时。
	c.js.CleanupPublisher()
	return ErrCloseTimeout
}

func (c *Client) logState(level logit.Level, event, subject string, err error, extra ...logit.Field) {
	// 生命周期取消不影响日志路由，连接收尾仍使用初始化时配置的 Logger。
	ctx := c.handlerCtx
	if !logit.LoggerFromContext(ctx).Enabled(level) {
		return
	}
	fields := []logit.Field{
		logit.Str("nats_name", c.name),
		logit.Str("nats_event", event),
	}
	if subject != "" {
		fields = append(fields, logit.Str("subject", subject))
	}
	if err != nil {
		fields = append(fields, logit.Err(err))
	}
	fields = append(fields, extra...)
	logit.Output(ctx, level, 0, "nats connection", fields...)
}
