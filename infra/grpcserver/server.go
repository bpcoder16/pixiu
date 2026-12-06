package grpcserver

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

var (
	ErrClosed  = errors.New("grpcserver: closed")
	ErrStarted = errors.New("grpcserver: already started")
)

// Server 管理一个独立监听的 gRPC 实例，成功启动后不可重启。
type Server struct {
	config   Config
	server   *grpc.Server
	listener handshakeListener

	// 启动和 RPC 在同一把锁下登记，停收后 work 不再增加。
	mu      sync.Mutex
	started bool
	// control 用于监听地址解析，其取消状态也标记 Run 和 RPC 入口已停收。
	control context.Context
	// stopControl 由首次 Stop 调用，用于取消 control 并封闭新工作入口。
	stopControl context.CancelFunc
	// work 跟踪 Run 和已接纳的 RPC，排空协程据此等待监听清理和业务返回。
	work sync.WaitGroup
	// active 保存在途 RPC 的取消函数，强关时可在底层连接收尾前通知业务。
	active map[context.Context]context.CancelFunc
	// force 由 Cancel 关闭，通知排空协程强制关闭连接。
	force chan struct{}
	// forceOnce 保证并发或重复调用 Cancel 时只关闭一次 force。
	forceOnce sync.Once
	// done 在连接和所有登记工作收尾后关闭，通知所有 Wait 调用者。
	done chan struct{}
}

// New 校验配置并预检全部服务。构造成功后由 Run 开始监听。
func New(cfg Config, register RegisterFunc, opts ...Option) (*Server, error) {
	if err := cfg.normalize(); err != nil {
		return nil, err
	}
	if register == nil {
		return nil, errors.New("grpcserver: nil register function")
	}
	var o options
	if err := o.apply(opts); err != nil {
		return nil, err
	}
	r := &registrar{services: make(map[string]registration)}
	if err := register(r); err != nil {
		return nil, fmt.Errorf("grpcserver: register: %w", err)
	}
	if r.err != nil {
		return nil, r.err
	}
	if len(r.services) == 0 {
		return nil, errors.New("grpcserver: no services registered")
	}

	s := &Server{
		config: cfg,
		listener: handshakeListener{
			pending: make(map[net.Conn]struct{}),
		},
		active: make(map[context.Context]context.CancelFunc),
		force:  make(chan struct{}),
		done:   make(chan struct{}),
	}
	s.control, s.stopControl = context.WithCancel(context.Background())
	s.server = grpc.NewServer(
		grpc.Creds(plaintextCredentials{insecure.NewCredentials()}),
		grpc.UnaryInterceptor(s.unary),
		grpc.StreamInterceptor(s.stream),
		grpc.MaxRecvMsgSize(cfg.MaxRecvMsgSize),
		grpc.MaxSendMsgSize(cfg.MaxSendMsgSize),
		grpc.MaxConcurrentStreams(cfg.MaxConcurrentStreams),
		grpc.ConnectionTimeout(cfg.ConnectionTimeout),
		grpc.ChainUnaryInterceptor(o.unary...),
		grpc.ChainStreamInterceptor(o.stream...),
	)
	for _, service := range r.services {
		s.server.RegisterService(&service.desc, service.impl)
	}
	return s, nil
}

// Run 阻塞提供服务。监听失败可重试，正常停服返回 nil。
func (s *Server) Run() error {
	s.mu.Lock()
	if s.control.Err() != nil {
		s.mu.Unlock()
		return ErrClosed
	}
	if s.started {
		s.mu.Unlock()
		return ErrStarted
	}
	s.started = true
	s.work.Add(1)
	s.mu.Unlock()
	defer s.work.Done()

	// 监听可能涉及地址解析，不能持锁阻塞 Stop。绑定后再检查停收状态。
	var lc net.ListenConfig
	ln, err := lc.Listen(s.control, "tcp", s.config.Addr)
	if err != nil {
		s.mu.Lock()
		s.started = false
		s.mu.Unlock()
		if errors.Is(err, context.Canceled) && s.control.Err() != nil {
			return nil
		}
		return fmt.Errorf("grpcserver: listen: %w", err)
	}
	if s.control.Err() != nil {
		return ln.Close()
	}
	// Serve 接管 Listener，包含绑定后到 Serve 交接之间发生停收的情况。
	s.listener.Listener = ln
	err = s.server.Serve(&s.listener)
	if errors.Is(err, grpc.ErrServerStopped) {
		return nil
	}
	return err
}
