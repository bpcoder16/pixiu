// Package httpserver 提供独立 HTTP 服务端、普通请求停收和实际排空，不管理 WebSocket 等已接管连接。
// 网络超时和请求头上限见 [Config]。业务执行期限由 Handler 通过 context 单独控制。
//
// 启动日志使用 logit。http.Server.ErrorLog 沿用标准库 log 的默认日志器，默认写入 stderr。
//
// # 服务启停
//
// 接入 apprun 时，Run 回调可将启动与停收竞争产生的 [ErrClosed] 转为 nil，监听失败等其他错误原样返回。
//
// 独立运行时，收到停机信号或 Run 返回后，先调用 Stop 停收，再用独立的限时 context 调用 Wait。
// 若 Wait 返回错误，调用 Cancel 通知在途请求取消。以下示例需导入 context、errors、net/http、
// os、os/signal、syscall、time 和 httpserver。
//
//	server, err := httpserver.New(httpserver.Config{
//		Addr: ":8888",
//	}, http.NotFoundHandler())
//	if err != nil {
//		return err
//	}
//	stop, release := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
//	defer release()
//	ran := make(chan error, 1)
//	go func() { ran <- server.Run() }()
//	var runErr error
//	select {
//	case runErr = <-ran:
//	case <-stop.Done():
//	}
//	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
//	defer cancel()
//	stopErr := server.Stop()
//	waitErr := server.Wait(ctx)
//	if waitErr != nil {
//		server.Cancel()
//	}
//	return errors.Join(runErr, stopErr, waitErr)
//
// 无论排空是否超时，应用都应在限定时间内回收共享资源，最后关闭日志再退出。
//
// # 文件上传
//
// 上传接口应自行限制请求体大小。在解析 multipart 表单或绑定参数前，针对实际用于解析的请求 r
// 登记延迟清理，确保 Handler 正常返回、出错或因取消退出时都会尝试删除临时文件。
//
//	defer func() {
//		if r.MultipartForm != nil {
//			_ = r.MultipartForm.RemoveAll()
//		}
//	}()
package httpserver
