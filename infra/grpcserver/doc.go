// Package grpcserver 提供独立 TCP 监听的 gRPC 服务端，支持标准生成代码和四种 RPC。
// New 在监听前预检全部业务服务。Addr 默认为 :9090，单条消息收发上限默认各为
// 4 MiB，连接建立期限默认 10 秒。当前使用明文，业务负责认证与异常恢复。
//
// 下例接收官方互操作协议的服务实现，宿主可替换为自己的生成接口和注册函数。
// 需要导入 github.com/bpcoder16/pixiu/infra/grpcserver、google.golang.org/grpc
// 及别名为 pb 的 google.golang.org/grpc/interop/grpc_testing。
//
//	func newServer(handler pb.TestServiceServer) (*grpcserver.Server, error) {
//		return grpcserver.New(
//			grpcserver.Config{
//				Addr: "127.0.0.1:9090",
//			},
//			func(r grpc.ServiceRegistrar) error {
//				pb.RegisterTestServiceServer(r, handler)
//				return nil
//			},
//		)
//	}
//
// Run 阻塞提供服务。独立运行时，从其他 goroutine 调用 Stop 停收，使用有期限的
// Wait(ctx) 等待排空。Wait 失败后调用 Cancel 兜底，不能依赖业务一定响应取消。
// Stop 和 Cancel 都不等待业务结束。只有 Wait 返回 nil 才确认实际排空。
//
// 托管运行时将下列声明交给 apprun.Manager。需另行导入 errors 及
// github.com/bpcoder16/pixiu/infra/apprun。管理器可能在 Run 进入前发起停收。
//
//	service := apprun.Service{
//		Name: "grpc:internal",
//		Run: func() error {
//			err := server.Run()
//			if errors.Is(err, grpcserver.ErrClosed) {
//				return nil
//			}
//			return err
//		},
//		Stop:   server.Stop,
//		Wait:   server.Wait,
//		Cancel: server.Cancel,
//	}
package grpcserver
