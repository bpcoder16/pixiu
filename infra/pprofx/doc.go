// Package pprofx 提供独立的 Go 运行时诊断 http.Handler，供 go tool pprof 和 go tool trace 采集样本。
// New 和 NewWithConfig 只构造 Handler，不启动监听、不注册全局路由，也不修改进程采样率。
// 样本可能包含内部堆栈，宿主应使用独立回环端口，限制访问并管理停机。
//
// # 默认端点
//
// 将 pprofx.New() 交给专用的 HTTP 服务。GET /debug/pprof/ 列出已启用端点。
// 默认提供 profile、heap、allocs、goroutine 和 trace，可通过 Config 的 DisableCPU、DisableHeap、
// DisableAllocs、DisableGoroutine 和 DisableTrace 分别关闭。关闭堆或分配端点不会修改 runtime.MemProfileRate。
//
// 采集请求通过校验后，若请求上下文已取消或超时，返回 503，正文为空。
// CPU 分析和执行跟踪按请求启动，采集过程中取消请求会提前结束计时。
// profile?seconds=10 采集 10 秒，默认和上限均为 30 秒。trace 默认跟踪 1 秒，最多可请求 5 秒。
// 写入期限从采集前开始计算。profile 在请求采样时长上预留 3 秒生成、压缩和写出样本，
// trace 在请求跟踪时长上预留 1 秒写完剩余数据。预留时间不延长采集计时。
// 宿主若要求更严格的写入期限，应通过请求 Context 的 Deadline 传递。
// profile 和 trace 会采用更早的请求截止时间。仅在中间件中调用 SetWriteDeadline
// 设置的期限可能被覆盖。传输超时可能导致结果不完整。
//
// 普通快照不单独设置写入期限。宿主应设置写入超时，避免慢客户端长期占用采集名额。
// 诊断端点建议跳过通用响应压缩中间件。自定义 ResponseWriter 应实现 Unwrap 或
// SetWriteDeadline，否则只能依赖宿主的写入超时。
//
// 快照默认返回二进制样本，debug=1 返回文本。线上优先用默认格式排查协程堆积。
// goroutine?debug=2 逐个打印堆栈时会暂停业务协程，缓冲区扩容时可能多次暂停，
// 并产生较多临时内存分配。Go 1.27 会截断超过 64 MiB 的输出。
//
// 进程内所有 pprofx Handler 同时仅允许一次采集，繁忙时返回 429。
// 仅支持 GET，未启用的端点返回 404，非法参数返回 400。
// 400、405、429 和 500 响应带有 X-Go-Pprof: 1，供 go tool pprof 显示错误详情。
//
// # 可选采样
//
// 排查锁竞争时，在负责诊断服务的函数中启用 EnableMutex 并显式启动采样。
// 下例需导入 net/http、time 和 github.com/bpcoder16/pixiu/infra/pprofx。
//
//	func serveDiagnostics() error {
//		cfg := pprofx.Config{
//			EnableMutex: true,
//		}
//		server := &http.Server{
//			Addr:              "127.0.0.1:6060",
//			Handler:           pprofx.NewWithConfig(cfg),
//			ReadHeaderTimeout: 5 * time.Second,
//			WriteTimeout:      45 * time.Second,
//		}
//		stop := cfg.StartSampling()
//		defer stop()
//		return server.ListenAndServe()
//	}
//
// mutex 和 block 默认关闭，分别通过 EnableMutex 和 EnableBlock 开放。StartSampling 按所选项修改进程级采样率，
// 每个进程应由同一处管理，避免与其他采样器同时设置。锁竞争平均每 10 次采集一次，清理时恢复旧值。
// 阻塞按累计阻塞时间每 1 毫秒采样，Go 不提供旧值查询，必须独占控制，清理时关闭。
package pprofx
