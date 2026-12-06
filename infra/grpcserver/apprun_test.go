package grpcserver_test

import (
	"context"
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/bpcoder16/pixiu/infra/apprun"
	"github.com/bpcoder16/pixiu/infra/grpcserver"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	pb "google.golang.org/grpc/interop/grpc_testing"
)

type blockedStreamService struct {
	pb.UnimplementedTestServiceServer
	entered chan context.Context
	release chan struct{}
}

func (s *blockedStreamService) StreamingOutputCall(_ *pb.StreamingOutputCallRequest, stream pb.TestService_StreamingOutputCallServer) error {
	s.entered <- stream.Context()
	// 模拟收到取消后仍在使用共享资源的业务，直到测试显式允许退出。
	<-s.release
	return stream.Context().Err()
}

func TestManagerTimeoutCancelsStreamBeforeHandlerReturns(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	if err := ln.Close(); err != nil {
		t.Fatal(err)
	}

	handler := &blockedStreamService{
		entered: make(chan context.Context, 1),
		release: make(chan struct{}),
	}
	release := sync.OnceFunc(func() { close(handler.release) })
	server, err := grpcserver.New(grpcserver.Config{Addr: addr}, func(r grpc.ServiceRegistrar) error {
		pb.RegisterTestServiceServer(r, handler)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		release()
		server.Cancel()
	}()

	manager, err := apprun.New(80 * time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	if err := manager.Register(apprun.Service{
		Name:   "grpc:internal",
		Run:    server.Run,
		Stop:   server.Stop,
		Wait:   server.Wait,
		Cancel: server.Cancel,
	}); err != nil {
		t.Fatal(err)
	}
	runCtx, shutdown := context.WithCancel(t.Context())
	defer shutdown()
	done := make(chan error, 1)
	go func() { done <- manager.Run(runCtx) }()

	conn, err := grpc.NewClient("passthrough:///"+addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	// RPC 不继承管理器的停机信号，避免由客户端取消造成假阳性。
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	stream, err := pb.NewTestServiceClient(conn).StreamingOutputCall(ctx, &pb.StreamingOutputCallRequest{}, grpc.WaitForReady(true))
	if err != nil {
		t.Fatal(err)
	}
	var rpcCtx context.Context
	select {
	case rpcCtx = <-handler.entered:
	case <-ctx.Done():
		t.Fatal("流未进入 Handler")
	}
	shutdown()
	select {
	case err := <-done:
		if !errors.Is(err, apprun.ErrShutdownTimeout) || !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("管理器未按统一期限返回: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("管理器等待了未释放的 Handler")
	}
	// 管理器返回后即可回收共享资源，此时业务必须已收到取消通知。
	if !errors.Is(rpcCtx.Err(), context.Canceled) {
		t.Fatalf("管理器返回时 RPC 取消状态 = %v", rpcCtx.Err())
	}
	if _, err := stream.Recv(); err == nil || ctx.Err() != nil {
		t.Fatalf("强关未及时结束客户端流: recv=%v, ctx=%v", err, ctx.Err())
	}
	if err := server.Wait(rpcCtx); !errors.Is(err, context.Canceled) {
		t.Fatalf("Handler 尚未返回，Wait 不应确认排空: %v", err)
	}
	release()
	if err := server.Wait(ctx); err != nil {
		t.Fatalf("释放 Handler 后排空失败: %v", err)
	}
}
