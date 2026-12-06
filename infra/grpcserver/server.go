package grpcserver

import (
	"errors"
	"fmt"
	"net"
	"sync"

	"google.golang.org/grpc"
)

var (
	ErrClosed  = errors.New("grpcserver: closed")
	ErrStarted = errors.New("grpcserver: already started")
)

// Server 管理一个独立监听的 gRPC 实例，成功启动后不可重启。
type Server struct {
	config Config
	server *grpc.Server

	mu      sync.Mutex
	started bool
	closed  bool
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

	server := grpc.NewServer(
		grpc.MaxRecvMsgSize(cfg.MaxRecvMsgSize),
		grpc.MaxSendMsgSize(cfg.MaxSendMsgSize),
		grpc.MaxConcurrentStreams(cfg.MaxConcurrentStreams),
		grpc.ConnectionTimeout(cfg.ConnectionTimeout),
		grpc.ChainUnaryInterceptor(o.unary...),
		grpc.ChainStreamInterceptor(o.stream...),
	)
	for _, service := range r.services {
		server.RegisterService(&service.desc, service.impl)
	}
	return &Server{config: cfg, server: server}, nil
}

func (s *Server) listen() (net.Listener, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, ErrClosed
	}
	if s.started {
		return nil, ErrStarted
	}
	ln, err := net.Listen("tcp", s.config.Addr)
	if err != nil {
		return nil, fmt.Errorf("grpcserver: listen: %w", err)
	}
	s.started = true
	return ln, nil
}

// Run 阻塞提供服务。监听失败可重试，正常停服返回 nil。
func (s *Server) Run() error {
	ln, err := s.listen()
	if err != nil {
		return err
	}
	// Serve 接管并关闭 Listener。Stop 可能发生在绑定与 Serve 交接之间。
	err = s.server.Serve(ln)
	if errors.Is(err, grpc.ErrServerStopped) {
		return nil
	}
	return err
}

// Stop 立即关闭监听和连接，可能中断在途 RPC，不等待业务 Handler 返回。
func (s *Server) Stop() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	s.mu.Unlock()
	s.server.Stop()
	return nil
}
