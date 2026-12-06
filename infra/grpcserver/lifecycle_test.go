package grpcserver

import (
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	pb "google.golang.org/grpc/interop/grpc_testing"
	"google.golang.org/grpc/status"
)

func TestStopBeforeRun(t *testing.T) {
	s, err := New(Config{}, registerTestService)
	if err != nil {
		t.Fatal(err)
	}
	if s.Wait(nil) == nil {
		t.Fatal("Wait 应拒绝 nil context")
	}
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if err := s.Wait(canceled); !errors.Is(err, context.Canceled) {
		t.Fatalf("停收前 Wait = %v", err)
	}
	if err := s.Stop(); err != nil {
		t.Fatal(err)
	}
	ctx, end := context.WithTimeout(t.Context(), 3*time.Second)
	defer end()
	if err := s.Wait(ctx); err != nil {
		t.Fatal(err)
	}
	if err := s.Wait(canceled); err != nil {
		t.Fatalf("完成后应优先返回排空结果: %v", err)
	}
	s.Cancel()
	if err := s.Run(); !errors.Is(err, ErrClosed) {
		t.Fatalf("Run = %v", err)
	}
}

func TestConcurrentRunStop(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	for range 30 {
		s, err := New(Config{Addr: "127.0.0.1:0"}, registerTestService)
		if err != nil {
			t.Fatal(err)
		}
		gate := make(chan struct{})
		run := make(chan error, 1)
		go func() {
			<-gate
			run <- s.Run()
		}()
		var wg sync.WaitGroup
		for range 3 {
			wg.Go(func() {
				<-gate
				s.Cancel()
			})
			wg.Go(func() {
				<-gate
				if err := s.Stop(); err != nil {
					t.Error(err)
				}
			})
		}
		close(gate)
		if err := s.Wait(ctx); err != nil {
			t.Fatal(err)
		}
		wg.Wait()
		select {
		case err := <-run:
			if err != nil && !errors.Is(err, ErrClosed) {
				t.Fatal(err)
			}
		case <-ctx.Done():
			t.Fatal("Run 未退出")
		}
	}
}

func blockedUnary(t *testing.T, ctx context.Context) (*Server, pb.TestServiceClient, context.Context, <-chan error, func()) {
	t.Helper()
	entered := make(chan context.Context, 1)
	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	block := func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		if _, ok := req.(*pb.SimpleRequest); ok {
			entered <- ctx
			<-release
		}
		return next(ctx, req)
	}
	s, client := startRPCServer(t, "drain", Config{}, OptUnaryInterceptors(block))
	t.Cleanup(unblock)
	result := make(chan error, 1)
	go func() {
		_, err := client.UnaryCall(ctx, &pb.SimpleRequest{})
		result <- err
	}()
	var rpc context.Context
	select {
	case rpc = <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	return s, client, rpc, result, unblock
}

func TestDrainUnaryAndStream(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	s, client, rpc, result, unblock := blockedUnary(t, ctx)
	stream, err := client.FullDuplexCall(ctx)
	if err != nil {
		t.Fatal(err)
	}
	exchange := func() {
		t.Helper()
		if err := stream.Send(&pb.StreamingOutputCallRequest{}); err != nil {
			t.Fatal(err)
		}
		if _, err := stream.Recv(); err != nil {
			t.Fatal(err)
		}
	}
	exchange()
	holdHandshake(t, s)
	stopped := make(chan error, 1)
	go func() { stopped <- s.Stop() }()
	select {
	case err := <-stopped:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("Stop 等待了在途业务")
	}
	waiting := make(chan error, 1)
	go func() { waiting <- s.Wait(ctx) }()
	short, end := context.WithTimeout(ctx, 20*time.Millisecond)
	defer end()
	if err := s.Wait(short); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("短 Wait = %v", err)
	}
	if rpc.Err() != nil {
		t.Fatalf("自然排空取消了 Unary: %v", rpc.Err())
	}
	// 即使 GOAWAY 还没到达客户端，封闭后也不能再进入宿主拦截器。
	if _, err := client.EmptyCall(ctx, &pb.Empty{}); status.Code(err) != codes.Unavailable {
		t.Fatalf("停收后调用 = %v", err)
	}
	unblock()
	if err := <-result; err != nil {
		t.Fatal(err)
	}
	exchange()
	if err := stream.CloseSend(); err != nil {
		t.Fatal(err)
	}
	if err := <-waiting; err != nil {
		t.Fatal(err)
	}
}

// 读取服务端 SETTINGS 的首字节，确认连接已被接纳，但不发送客户端前言。
func holdHandshake(t *testing.T, s *Server) net.Conn {
	t.Helper()
	conn, err := net.DialTimeout("tcp", s.config.Addr, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	_ = conn.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := conn.Read(make([]byte, 1)); err != nil {
		t.Fatal(err)
	}
	return conn
}

func TestCancelBeforeStop(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	s, _, rpc, result, unblock := blockedUnary(t, ctx)
	holdHandshake(t, s)
	s.Cancel()
	select {
	case <-rpc.Done():
	case <-time.After(time.Second):
		t.Fatal("取消通知被握手阻塞")
	}
	select {
	case err := <-result:
		if err == nil {
			t.Fatal("强关后调用成功")
		}
	case <-ctx.Done():
		t.Fatal("客户端连接没有关闭")
	}
	short, end := context.WithCancel(ctx)
	end()
	if err := s.Wait(short); !errors.Is(err, context.Canceled) {
		t.Fatalf("业务未返回时 Wait = %v", err)
	}
	unblock()
	if err := s.Wait(ctx); err != nil {
		t.Fatal(err)
	}
}

// 直接模拟已经通过传输层、尚未进入业务的调用，避免测试依赖 GOAWAY 的到达时序。
func TestStopClosesAdmission(t *testing.T) {
	s, err := New(Config{}, registerTestService)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Stop(); err != nil {
		t.Fatal(err)
	}
	_, err = s.unary(t.Context(), nil, nil, func(context.Context, any) (any, error) {
		t.Fatal("停收后接纳了 Unary")
		return nil, nil
	})
	if status.Code(err) != codes.Unavailable {
		t.Fatal(err)
	}
	err = s.stream(nil, &serverStream{ctx: t.Context()}, nil, func(any, grpc.ServerStream) error {
		t.Fatal("停收后接纳了 Stream")
		return nil
	})
	if status.Code(err) != codes.Unavailable {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if err := s.Wait(ctx); err != nil {
		t.Fatal(err)
	}
}

// 业务收到取消后可能直接返回 nil。分别检查两类拦截器，避免依赖断链时序。
func TestCanceledRPCResult(t *testing.T) {
	for _, businessErr := range []error{nil, status.Error(codes.Aborted, "aborted")} {
		for _, kind := range []string{"unary", "stream"} {
			t.Run(kind+"/"+status.Code(businessErr).String(), func(t *testing.T) {
				s, err := New(Config{}, registerTestService)
				if err != nil {
					t.Fatal(err)
				}
				ctx, end := context.WithTimeout(t.Context(), time.Second)
				defer end()
				if kind == "unary" {
					_, err = s.unary(ctx, nil, nil, func(context.Context, any) (any, error) {
						s.Cancel()
						return &pb.SimpleResponse{}, businessErr
					})
				} else {
					err = s.stream(nil, &serverStream{ctx: ctx}, nil, func(any, grpc.ServerStream) error {
						s.Cancel()
						return businessErr
					})
				}
				if businessErr != nil && err != businessErr {
					t.Fatalf("业务错误被覆盖: %v", err)
				}
				if businessErr == nil && status.Code(err) != codes.Canceled {
					t.Fatalf("取消后返回 %v", err)
				}
				if err := s.Wait(ctx); err != nil {
					t.Fatal(err)
				}
			})
		}
	}
}

func TestHandshakeHandoff(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	l := &handshakeListener{
		Listener: ln,
		pending:  make(map[net.Conn]struct{}),
	}
	t.Cleanup(func() { _ = l.Close() })
	client, err := net.DialTimeout("tcp", ln.Addr().String(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	conn, err := l.Accept()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	if err := conn.SetDeadline(time.Now().Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	// 明文 HTTP/2 需要原始 TCP 连接才能使用 grpc-go 的读缓冲池。
	raw, auth, err := (plaintextCredentials{}).ServerHandshake(conn)
	if _, ok := raw.(*net.TCPConn); !ok || auth != nil || err != nil {
		t.Fatalf("ServerHandshake = (%T, %v, %v)", raw, auth, err)
	}
	if err := conn.SetDeadline(time.Time{}); err != nil {
		t.Fatal(err)
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(l.pending) != 0 {
		t.Fatal("清除握手期限后仍在跟踪连接")
	}
}

func TestPendingHandshakeExpires(t *testing.T) {
	s, _ := startRPCServer(t, "timeout", Config{ConnectionTimeout: 100 * time.Millisecond})
	conn := holdHandshake(t, s)
	// 读完剩余 SETTINGS，要求服务端在客户端读期限前主动关闭连接。
	if _, err := io.Copy(io.Discard, conn); err != nil {
		t.Fatalf("握手超时未正常关闭连接: %v", err)
	}
	// grpc-go 在关闭失败连接后才清除握手期限，客户端可能先看到 EOF。
	deadline := time.Now().Add(time.Second)
	for {
		s.listener.mu.Lock()
		pending := len(s.listener.pending)
		s.listener.mu.Unlock()
		if pending == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("握手过期后仍在跟踪")
		}
		time.Sleep(time.Millisecond)
	}
}
