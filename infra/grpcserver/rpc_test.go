package grpcserver

import (
	"context"
	"io"
	"net"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	pb "google.golang.org/grpc/interop/grpc_testing"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type interopService struct {
	pb.UnimplementedTestServiceServer
	id string
}

func (s interopService) UnaryCall(_ context.Context, req *pb.SimpleRequest) (*pb.SimpleResponse, error) {
	return &pb.SimpleResponse{
		ServerId: s.id,
		Payload:  &pb.Payload{Body: make([]byte, req.ResponseSize)},
	}, nil
}

func (s interopService) StreamingOutputCall(_ *pb.StreamingOutputCallRequest, stream pb.TestService_StreamingOutputCallServer) error {
	for _, body := range []string{s.id, "end"} {
		if err := stream.Send(&pb.StreamingOutputCallResponse{Payload: &pb.Payload{Body: []byte(body)}}); err != nil {
			return err
		}
	}
	return nil
}

func (interopService) StreamingInputCall(stream pb.TestService_StreamingInputCallServer) error {
	var size int32
	for {
		req, err := stream.Recv()
		if err == io.EOF {
			return stream.SendAndClose(&pb.StreamingInputCallResponse{AggregatedPayloadSize: size})
		}
		if err != nil {
			return err
		}
		size += int32(len(req.GetPayload().GetBody()))
	}
}

func (interopService) FullDuplexCall(stream pb.TestService_FullDuplexCallServer) error {
	for {
		req, err := stream.Recv()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		if err := stream.Send(&pb.StreamingOutputCallResponse{Payload: req.Payload}); err != nil {
			return err
		}
	}
}

type secondService struct {
	pb.UnimplementedUnimplementedServiceServer
}

func (secondService) UnimplementedCall(context.Context, *pb.Empty) (*pb.Empty, error) {
	return &pb.Empty{}, nil
}

func startRPCServer(t *testing.T, id string, cfg Config, opts ...Option) (*Server, pb.TestServiceClient) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	cfg.Addr = ln.Addr().String()
	if err := ln.Close(); err != nil {
		t.Fatal(err)
	}
	s, err := New(cfg, func(r grpc.ServiceRegistrar) error {
		pb.RegisterTestServiceServer(r, interopService{id: id})
		pb.RegisterUnimplementedServiceServer(r, secondService{})
		return nil
	}, opts...)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- s.Run() }()
	t.Cleanup(func() {
		if err := s.Stop(); err != nil {
			t.Error(err)
		}
		select {
		case err := <-done:
			if err != nil {
				t.Error(err)
			}
		case <-time.After(5 * time.Second):
			t.Error("停收后 Run 未退出")
		}
	})

	conn, err := grpc.NewClient("passthrough:///"+cfg.Addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	// 通过同一连接上的第二个 Service 确认监听就绪，避免依赖固定的启动时间。
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if _, err := pb.NewUnimplementedServiceClient(conn).UnimplementedCall(ctx, &pb.Empty{}, grpc.WaitForReady(true)); err != nil {
		t.Fatal(err)
	}
	return s, pb.NewTestServiceClient(conn)
}

func TestRPCInstancesAndLimits(t *testing.T) {
	req := &pb.SimpleRequest{
		Payload:      &pb.Payload{Body: []byte("request")},
		ResponseSize: 10,
	}
	res := &pb.SimpleResponse{
		ServerId: "A",
		Payload:  &pb.Payload{Body: make([]byte, req.ResponseSize)},
	}
	_, a := startRPCServer(t, "A", Config{
		MaxRecvMsgSize: proto.Size(req),
		MaxSendMsgSize: proto.Size(res),
	})
	_, b := startRPCServer(t, "B", Config{})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	// 恰好达到两个上限应成功。每次只扩大一个方向，验证收发上限独立生效。
	got, err := a.UnaryCall(ctx, req)
	if err != nil || !proto.Equal(got, res) {
		t.Fatalf("边界请求返回 %v, %v", got, err)
	}
	req.Payload.Body = append(req.Payload.Body, '!')
	if _, err := a.UnaryCall(ctx, req); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("超出接收上限返回 %v", err)
	}
	req.Payload = nil
	req.ResponseSize++
	if _, err := a.UnaryCall(ctx, req); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("超出发送上限返回 %v", err)
	}
	got, err = b.UnaryCall(ctx, req)
	if err != nil || got.GetServerId() != "B" || len(got.GetPayload().GetBody()) != 11 {
		t.Fatalf("独立实例返回 %v, %v", got, err)
	}
}

func TestRPCStreams(t *testing.T) {
	_, client := startRPCServer(t, "A", Config{})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	out, err := client.StreamingOutputCall(ctx, &pb.StreamingOutputCallRequest{})
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"A", "end"} {
		got, err := out.Recv()
		if err != nil || string(got.GetPayload().GetBody()) != want {
			t.Fatalf("服务端流返回 %v, %v, 期望 %q", got, err, want)
		}
	}
	if _, err := out.Recv(); err != io.EOF {
		t.Fatalf("服务端流结束返回 %v", err)
	}

	in, err := client.StreamingInputCall(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, body := range []string{"one", "two"} {
		if err := in.Send(&pb.StreamingInputCallRequest{Payload: &pb.Payload{Body: []byte(body)}}); err != nil {
			t.Fatal(err)
		}
	}
	result, err := in.CloseAndRecv()
	if err != nil || result.GetAggregatedPayloadSize() != 6 {
		t.Fatalf("客户端流返回 %v, %v", result, err)
	}

	bidi, err := client.FullDuplexCall(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, body := range []string{"first", "second"} {
		req := &pb.StreamingOutputCallRequest{Payload: &pb.Payload{Body: []byte(body)}}
		if err := bidi.Send(req); err != nil {
			t.Fatal(err)
		}
		got, err := bidi.Recv()
		if err != nil || !proto.Equal(got.GetPayload(), req.Payload) {
			t.Fatalf("双向流返回 %v, %v, 期望 %q", got, err, body)
		}
	}
	if err := bidi.CloseSend(); err != nil {
		t.Fatal(err)
	}
	if _, err := bidi.Recv(); err != io.EOF {
		t.Fatalf("双向流结束返回 %v", err)
	}
}
