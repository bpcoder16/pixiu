package httpserver

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/bpcoder16/pixiu/logit"
)

var (
	ErrClosed  = errors.New("httpserver: closed")
	ErrStarted = errors.New("httpserver: already started")
)

// Config 配置监听地址、网络超时和请求头上限。各字段的零值使用默认配置。
// 仅 ReadTimeout 和 WriteTimeout 允许负值。网络超时不替代业务 context 的执行期限。
type Config struct {
	// Addr 是 Run 使用的监听地址，默认为 :8888。
	Addr string `mapstructure:"addr"`
	// ReadHeaderTimeout 限制读取请求头的时间，默认 5 秒。
	// 调小 ReadTimeout 或将其设为负值都不会改变此期限。
	ReadHeaderTimeout time.Duration `mapstructure:"readHeaderTimeout"`
	// ReadTimeout 限制读取完整请求的总时间，默认 10 秒，负值禁用。
	// 读取请求头的耗时计入总时间，开始读取请求体时不会重新计时。
	ReadTimeout time.Duration `mapstructure:"readTimeout"`
	// WriteTimeout 是读完请求头后的响应写入期限，默认 15 秒，负值禁用。
	WriteTimeout time.Duration `mapstructure:"writeTimeout"`
	// IdleTimeout 是长连接等待下一次请求的最长时间，默认 60 秒。
	IdleTimeout time.Duration `mapstructure:"idleTimeout"`
	// MaxHeaderBytes 限制请求行与请求头的总字节数，默认 64 KiB。
	// 请求体大小由 Handler 使用 [http.MaxBytesReader] 等方式另行限制。
	MaxHeaderBytes int `mapstructure:"maxHeaderBytes"`
}

// Server 管理普通 HTTP 连接。WebSocket 等已接管的连接由调用方关闭。
// 零值不可用。须通过 [New] 构造并使用返回的指针，不可复制 Server 值。
type Server struct {
	// config 保存已填入默认值的配置,构造完成后不再修改。
	config Config
	// http 承载请求处理、连接管理和排空,由本实例控制其生命周期。
	http *http.Server
	// ctx 是业务请求的父 context，仅在显式 Cancel 或实际排空结束时取消。
	ctx context.Context
	// cancel 通知在途请求停止；不能强杀忽略取消的 Handler。
	cancel context.CancelFunc

	// mu 保护 started、closing 和启动/请求工作登记,协调并发启动与关闭。
	mu sync.Mutex
	// started 在监听成功并通过状态校验后置为 true,不再重置,保证实例只启动一次。
	started bool
	// closing 在 Stop 时封闭新请求及后续启动。
	closing bool
	// closeErr 在 done 关闭前发布，仅由 Wait 读取。
	closeErr error
	done     chan struct{}
	work     sync.WaitGroup
}

// New 校验配置并构造实例，不启动监听。
// handler 必须可调用。New 拒绝 nil 接口，调用方还应避免传入带类型的 nil 值。
func New(cfg Config, handler http.Handler) (*Server, error) {
	if handler == nil {
		return nil, errors.New("httpserver: nil handler")
	}
	if cfg.ReadHeaderTimeout < 0 || cfg.IdleTimeout < 0 || cfg.MaxHeaderBytes < 0 {
		return nil, errors.New("httpserver: negative limit or timeout")
	}
	if cfg.Addr == "" {
		cfg.Addr = ":8888"
	}
	if cfg.ReadHeaderTimeout == 0 {
		cfg.ReadHeaderTimeout = 5 * time.Second
	}
	if cfg.ReadTimeout == 0 {
		cfg.ReadTimeout = 10 * time.Second
	}
	if cfg.WriteTimeout == 0 {
		cfg.WriteTimeout = 15 * time.Second
	}
	if cfg.IdleTimeout == 0 {
		cfg.IdleTimeout = time.Minute
	}
	if cfg.MaxHeaderBytes == 0 {
		cfg.MaxHeaderBytes = 64 << 10
	}
	ctx, cancel := context.WithCancel(context.Background())
	s := &Server{
		config: cfg,
		http: &http.Server{
			Addr:              cfg.Addr,
			ReadHeaderTimeout: cfg.ReadHeaderTimeout,
			ReadTimeout:       cfg.ReadTimeout,
			WriteTimeout:      cfg.WriteTimeout,
			IdleTimeout:       cfg.IdleTimeout,
			MaxHeaderBytes:    cfg.MaxHeaderBytes,
		},
		done:   make(chan struct{}),
		ctx:    ctx,
		cancel: cancel,
	}
	// 接纳与停收使用同一把门，Wait 开始后不再增加工作计数。
	s.http.BaseContext = func(net.Listener) context.Context { return ctx }
	s.http.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		if s.closing {
			s.mu.Unlock()
			http.Error(w, "server stopping", http.StatusServiceUnavailable)
			return
		}
		s.work.Add(1)
		s.mu.Unlock()
		defer s.work.Done()
		handler.ServeHTTP(w, r)
		// 强关异步执行，已取消的请求可能先返回，禁止 net/http 此时补发默认 200。
		if s.ctx.Err() != nil {
			panic(http.ErrAbortHandler)
		}
	})
	return s, nil
}

func (s *Server) start() error {
	s.mu.Lock()
	if s.closing {
		s.mu.Unlock()
		return ErrClosed
	}
	if s.started {
		s.mu.Unlock()
		return ErrStarted
	}
	s.started = true
	s.mu.Unlock()
	return nil
}

func (s *Server) serve(listener net.Listener) error {
	err := s.http.Serve(listener)
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

// Run 监听配置地址并阻塞运行。监听失败时返回包装后的监听错误，允许重试。
// 监听前和监听成功后都会检查实例状态。已开始停收时返回 [ErrClosed]，已启动且未停收时返回 [ErrStarted]。
// 通过启动检查后，因正常停收退出时返回 nil。仍需调用 [Server.Wait] 确认请求排空。
func (s *Server) Run() error {
	// 先返回已确定的生命周期错误,避免被监听错误掩盖;监听后仍需检查并发状态变更。
	s.mu.Lock()
	if s.closing {
		s.mu.Unlock()
		return ErrClosed
	}
	if s.started {
		s.mu.Unlock()
		return ErrStarted
	}
	// 监听前登记，覆盖启动日志和 Serve 交接；后登记的 listener 清理先于 Done 执行。
	s.work.Add(1)
	s.mu.Unlock()
	defer s.work.Done()
	ln, err := net.Listen("tcp", s.config.Addr)
	if err != nil {
		return fmt.Errorf("httpserver: listen: %w", err)
	}
	defer func() {
		// Serve 会关闭 listener,这里兜底提前退出;忽略清理错误以保留主要操作的返回结果。
		_ = ln.Close()
	}()
	if startErr := s.start(); startErr != nil {
		return startErr
	}
	if logit.InfoEnabled(s.ctx) {
		logit.Info(s.ctx, "HTTPServerStart", logit.Str("addr", ln.Addr().String()))
	}
	return s.serve(ln)
}

// Stop 停止接纳新请求并异步启动排空，不等待在途 Handler 返回。
// 可在 [Server.Run] 之前或与其并发调用。重复调用复用同一次排空。
func (s *Server) Stop() error {
	s.mu.Lock()
	if s.closing {
		s.mu.Unlock()
		return nil
	}
	s.closing = true
	s.mu.Unlock()
	go func() {
		// 只由外部 Wait 的 context 限制等待，不在这里另起组件计时器。
		// Cancel 中断自然排空，由同一个协程强关连接，避免阻塞其他服务的取消通知。
		err := s.http.Shutdown(s.ctx)
		if errors.Is(err, context.Canceled) {
			err = s.http.Close()
		}
		s.work.Wait()
		s.closeErr = err
		s.cancel()
		close(s.done)
	}()
	return nil
}

// Wait 等待启动过程收尾、普通连接排空及在途 Handler 返回。返回 nil 才能确认排空完成。
// Wait 不发起停收。若始终未调用 [Server.Stop] 或 [Server.Cancel]，传入不可取消的 ctx 会一直阻塞。
// ctx 到期或被取消只结束本次等待，不会取消在途请求。
func (s *Server) Wait(ctx context.Context) error {
	if ctx == nil {
		return errors.New("httpserver: nil wait context")
	}
	select {
	case <-s.done:
		return s.closeErr
	default:
	}
	select {
	case <-s.done:
		return s.closeErr
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Cancel 先调用 [Server.Stop]，再同步取消在途请求的父 context。剩余普通连接由排空协程异步强制关闭。
// 忽略取消信号的 Handler 仍可继续运行。若 Handler 在取消后先于连接关闭返回，
// 服务端会通过 panic(http.ErrAbortHandler) 中止响应，避免补发默认 200。
// 已发送的数据无法撤回，尚未刷出的数据可能无法送达。
func (s *Server) Cancel() {
	_ = s.Stop()
	s.cancel()
}
