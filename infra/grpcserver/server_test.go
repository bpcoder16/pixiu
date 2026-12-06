package grpcserver

import (
	"context"
	"errors"
	"net"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	pb "google.golang.org/grpc/interop/grpc_testing"
	"google.golang.org/grpc/status"
)

func registerTestService(r grpc.ServiceRegistrar) error {
	pb.RegisterTestServiceServer(r, &pb.UnimplementedTestServiceServer{})
	return nil
}

func TestConstruction(t *testing.T) {
	s, err := New(Config{}, registerTestService)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Stop()
	want := Config{
		Addr:              ":9090",
		MaxRecvMsgSize:    4 << 20,
		MaxSendMsgSize:    4 << 20,
		ConnectionTimeout: 10 * time.Second,
	}
	if s.config != want {
		t.Fatalf("defaults = %+v, want %+v", s.config, want)
	}
	for _, tc := range []struct {
		name string
		cfg  Config
		opts []Option
	}{
		{"recv", Config{MaxRecvMsgSize: -1}, nil},
		{"send", Config{MaxSendMsgSize: -1}, nil},
		{"timeout", Config{ConnectionTimeout: -1}, nil},
		{"option", Config{}, []Option{nil}},
		{"unary", Config{}, []Option{OptUnaryInterceptors(nil)}},
		{"stream", Config{}, []Option{OptStreamInterceptors(nil)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := New(tc.cfg, func(grpc.ServiceRegistrar) error {
				t.Fatal("invalid options reached registration")
				return nil
			}, tc.opts...)
			if err == nil {
				t.Fatal("expected configuration error")
			}
		})
	}
}

func TestRegistration(t *testing.T) {
	if _, err := New(Config{}, nil); err == nil {
		t.Fatal("accepted nil register")
	}
	if _, err := New(Config{}, func(grpc.ServiceRegistrar) error { return nil }); err == nil {
		t.Fatal("accepted empty registration")
	}
	cause := errors.New("business registration failed")
	_, err := New(Config{}, func(r grpc.ServiceRegistrar) error {
		_ = registerTestService(r)
		return cause
	})
	if !errors.Is(err, cause) {
		t.Fatalf("lost callback error: %v", err)
	}
	for name, change := range map[string]func(*grpc.ServiceDesc){
		"duplicate":        func(*grpc.ServiceDesc) {},
		"invalid name":     func(d *grpc.ServiceDesc) { d.ServiceName = "bad/service" },
		"health":           func(d *grpc.ServiceDesc) { d.ServiceName = "grpc.health.v1.Health" },
		"reflection":       func(d *grpc.ServiceDesc) { d.ServiceName = "grpc.reflection.v1.ServerReflection" },
		"reflection alpha": func(d *grpc.ServiceDesc) { d.ServiceName = "grpc.reflection.v1alpha.ServerReflection" },
		"no type":          func(d *grpc.ServiceDesc) { d.HandlerType = nil },
		"non pointer":      func(d *grpc.ServiceDesc) { d.HandlerType = 1 },
		"non interface":    func(d *grpc.ServiceDesc) { d.HandlerType = (*int)(nil) },
		"invalid method":   func(d *grpc.ServiceDesc) { d.Methods[0].MethodName = "bad.name" },
		"nil unary":        func(d *grpc.ServiceDesc) { d.Methods[0].Handler = nil },
		"nil stream":       func(d *grpc.ServiceDesc) { d.Streams[0].Handler = nil },
		"duplicate RPC":    func(d *grpc.ServiceDesc) { d.Streams[0].StreamName = d.Methods[0].MethodName },
	} {
		t.Run(name, func(t *testing.T) {
			d := pb.TestService_ServiceDesc
			d.Methods = append([]grpc.MethodDesc(nil), d.Methods...)
			d.Streams = append([]grpc.StreamDesc(nil), d.Streams...)
			change(&d)
			_, err := New(Config{}, func(r grpc.ServiceRegistrar) error {
				r.RegisterService(&d, &pb.UnimplementedTestServiceServer{})
				if name == "duplicate" {
					return registerTestService(r)
				}
				return nil
			})
			if err == nil || !strings.Contains(err.Error(), d.ServiceName) {
				t.Fatalf("missing service error: %v", err)
			}
		})
	}
	for _, impl := range []any{nil, (*pb.UnimplementedTestServiceServer)(nil), struct{}{}} {
		_, err := New(Config{}, func(r grpc.ServiceRegistrar) error {
			r.RegisterService(&pb.TestService_ServiceDesc, impl)
			return nil
		})
		if err == nil {
			t.Fatalf("accepted %T", impl)
		}
	}
	_, err = New(Config{}, func(r grpc.ServiceRegistrar) error {
		r.RegisterService(nil, struct{}{})
		return nil
	})
	if err == nil {
		t.Fatal("accepted nil descriptor")
	}
}

func TestRunRetryAndInterceptors(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	addr := ln.Addr().String()
	// 用响应中的标记验证选项按声明顺序组合，且不依赖真实业务实现。
	first := func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		return next(ctx, &pb.Empty{})
	}
	second := func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		if _, ok := req.(*pb.Empty); !ok {
			return nil, errors.New("wrong interceptor order")
		}
		return &pb.SimpleResponse{Username: "ok"}, nil
	}
	denyStream := func(any, grpc.ServerStream, *grpc.StreamServerInfo, grpc.StreamHandler) error {
		return status.Error(codes.PermissionDenied, "stream denied")
	}
	s, err := New(
		Config{Addr: addr},
		registerTestService,
		OptUnaryInterceptors(first),
		OptUnaryInterceptors(second),
		OptStreamInterceptors(denyStream),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Stop()
	var op *net.OpError
	if err := s.Run(); !errors.As(err, &op) {
		t.Fatalf("expected bind failure: %v", err)
	}
	if err := ln.Close(); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- s.Run() }()
	cc, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer cc.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	client := pb.NewTestServiceClient(cc)
	out, err := client.UnaryCall(ctx, &pb.SimpleRequest{}, grpc.WaitForReady(true))
	if err != nil || out.GetUsername() != "ok" {
		t.Fatalf("call after retry: %v %v", out, err)
	}
	stream, err := client.StreamingOutputCall(ctx, &pb.StreamingOutputCallRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := stream.Recv(); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("stream interceptor: %v", err)
	}
	if err := s.Run(); !errors.Is(err, ErrStarted) {
		t.Fatalf("second Run: %v", err)
	}
	if err := s.Stop(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("Run did not exit")
	}
	if err := s.Run(); !errors.Is(err, ErrClosed) {
		t.Fatalf("Run after stop: %v", err)
	}
}
