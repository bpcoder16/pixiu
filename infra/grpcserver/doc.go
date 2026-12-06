// Package grpcserver 提供独立 TCP 监听的 gRPC 服务端，支持标准生成代码和四种 RPC。
// New 在监听前预检全部业务服务。Addr 默认为 :9090，单条消息收发上限默认各为
// 4 MiB，连接建立期限默认 10 秒。当前使用明文，Stop 会立即中断在途 RPC。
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
// 构造成功后由宿主调用阻塞的 Run，并在退出时从其他 goroutine 调用 Stop。
// 业务负责认证与异常恢复。当前尚未提供 apprun 所需的 Wait 和 Cancel。
package grpcserver
