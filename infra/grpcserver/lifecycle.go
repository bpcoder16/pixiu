package grpcserver

import (
	"context"
	"errors"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// 在宿主拦截器之前登记整次 RPC，保留来访请求的期限、取消和元数据。
func (s *Server) admit(parent context.Context) (context.Context, context.CancelFunc, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.control.Err() != nil {
		return nil, nil, status.Error(codes.Unavailable, "grpcserver: shutting down")
	}
	ctx, cancel := context.WithCancel(parent)
	s.active[ctx] = cancel
	s.work.Add(1)
	return ctx, cancel, nil
}

func (s *Server) finish(ctx context.Context, cancel context.CancelFunc) {
	cancel()
	s.mu.Lock()
	delete(s.active, ctx)
	s.mu.Unlock()
	s.work.Done()
}

func (s *Server) unary(ctx context.Context, req any, _ *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
	ctx, cancel, err := s.admit(ctx)
	if err != nil {
		return nil, err
	}
	defer s.finish(ctx, cancel)
	resp, err := next(ctx, req)
	// 强关前业务可能因取消提前返回 nil，不能向客户端报告成功。
	if err == nil && ctx.Err() != nil {
		return nil, status.FromContextError(ctx.Err()).Err()
	}
	return resp, err
}

type serverStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (stream *serverStream) Context() context.Context { return stream.ctx }

func (s *Server) stream(srv any, stream grpc.ServerStream, _ *grpc.StreamServerInfo, next grpc.StreamHandler) error {
	ctx, cancel, err := s.admit(stream.Context())
	if err != nil {
		return err
	}
	defer s.finish(ctx, cancel)
	err = next(srv, &serverStream{ServerStream: stream, ctx: ctx})
	if err == nil && ctx.Err() != nil {
		return status.FromContextError(ctx.Err()).Err()
	}
	return err
}

// Stop 封闭新 RPC 并异步排空已有工作，可在 Run 前调用。
func (s *Server) Stop() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.control.Err() == nil {
		s.stopControl()
		go s.drain()
	}
	return nil
}

func (s *Server) drain() {
	// GracefulStop 可能被长流阻塞，排空期间仍须响应强关信号。
	graceful := make(chan struct{})
	go func() {
		s.server.GracefulStop()
		close(graceful)
	}()
	select {
	case <-graceful:
	case <-s.force:
		s.server.Stop()
		<-graceful
	}
	// 连接关闭不代表业务已退出，还要等待启动交接和拦截器实际返回。
	s.work.Wait()
	close(s.done)
}

// Wait 只观察排空结果。ctx 到期不影响其他等待者，也不取消业务。
func (s *Server) Wait(ctx context.Context) error {
	if ctx == nil {
		return errors.New("grpcserver: nil wait context")
	}
	select {
	case <-s.done:
		return nil
	default:
	}
	select {
	case <-s.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Cancel 返回前通知在途业务取消，连接由排空协程异步强关。
func (s *Server) Cancel() {
	_ = s.Stop()
	s.forceOnce.Do(func() {
		// 已封闭入口，接管剩余取消函数。锁外通知，避免业务收尾与取消互相阻塞。
		s.mu.Lock()
		active := s.active
		s.active = nil
		s.mu.Unlock()
		for _, cancel := range active {
			cancel()
		}
		close(s.force)
	})
}
