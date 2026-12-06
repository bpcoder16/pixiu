package grpcserver

import (
	"errors"
	"time"

	"google.golang.org/grpc"
)

// Config 配置 gRPC 服务端的监听地址、消息大小和连接限制。
type Config struct {
	// Addr 是 Run 使用的 TCP 监听地址，空值使用 :9090。
	Addr string `mapstructure:"addr"`
	// MaxRecvMsgSize 是单条接收消息的大小上限，单位为字节，零值使用 4 MiB。
	MaxRecvMsgSize int `mapstructure:"maxRecvMsgSize"`
	// MaxSendMsgSize 是单条发送消息的大小上限，单位为字节，零值使用 4 MiB。
	MaxSendMsgSize int `mapstructure:"maxSendMsgSize"`
	// MaxConcurrentStreams 限制单连接并发流数，零值由 grpc-go 设为 4,294,967,295（math.MaxUint32）。
	MaxConcurrentStreams uint32 `mapstructure:"maxConcurrentStreams"`
	// ConnectionTimeout 限制连接建立和握手，零值使用 10 秒。RPC 期限独立计算。
	ConnectionTimeout time.Duration `mapstructure:"connectionTimeout"`
}

func (c *Config) normalize() error {
	if c.MaxRecvMsgSize < 0 || c.MaxSendMsgSize < 0 || c.ConnectionTimeout < 0 {
		return errors.New("grpcserver: negative message size or connection timeout")
	}
	if c.Addr == "" {
		c.Addr = ":9090"
	}
	if c.MaxRecvMsgSize == 0 {
		c.MaxRecvMsgSize = 4 << 20
	}
	if c.MaxSendMsgSize == 0 {
		c.MaxSendMsgSize = 4 << 20
	}
	if c.ConnectionTimeout == 0 {
		c.ConnectionTimeout = 10 * time.Second
	}
	return nil
}

// Option 在构造阶段配置服务端。
type Option func(*options)

// options 汇总 New 应用各个 Option 后得到的拦截器配置。
// 两类拦截器都可像 Gin 中间件一样，用于鉴权、日志记录和 panic 恢复。
// 两条拦截器链各自按添加顺序进入，最先添加的位于最外层。
type options struct {
	// unary 作用于一次请求和响应。
	// 例如，查询用户时，客户端发送一个用户 ID，服务端返回一条用户记录。
	unary []grpc.UnaryServerInterceptor
	// stream 作用于整条流，覆盖服务端流、客户端流和双向流。每条流进入拦截器链一次。
	// 例如，订阅订单事件时，客户端发起一次订阅，服务端在同一条流上持续发送事件。
	stream []grpc.StreamServerInterceptor
}

// OptUnaryInterceptors 按声明顺序追加 Unary 拦截器，最先声明的位于最外层。
func OptUnaryInterceptors(interceptors ...grpc.UnaryServerInterceptor) Option {
	return func(o *options) { o.unary = append(o.unary, interceptors...) }
}

// OptStreamInterceptors 按声明顺序追加流式拦截器，覆盖三种流式 RPC。
func OptStreamInterceptors(interceptors ...grpc.StreamServerInterceptor) Option {
	return func(o *options) { o.stream = append(o.stream, interceptors...) }
}

func (o *options) apply(opts []Option) error {
	for _, opt := range opts {
		if opt == nil {
			return errors.New("grpcserver: nil option")
		}
		opt(o)
	}
	for _, interceptor := range o.unary {
		if interceptor == nil {
			return errors.New("grpcserver: nil unary interceptor")
		}
	}
	for _, interceptor := range o.stream {
		if interceptor == nil {
			return errors.New("grpcserver: nil stream interceptor")
		}
	}
	return nil
}
