// Package logit 是 pixiu 的日志模块:门面与核心同包,零第三方依赖,性能优先。
//
// 日常使用(不需要轮转时只需 import logit 一个包):
//
//	logger := logit.MustNew(logit.OptWriter(logit.Stdout()))
//	logit.SetDefault(logger) // 显式启用默认日志
//	defer logit.Close(logger)
//	ctx := logit.NewRequestScope(context.Background(), logit.NewLogID())
//	logit.AddField(ctx, logit.Str("uid", "42"))    // 请求级字段
//	logit.Info(ctx, "user login", logit.Int("uid", 42))
//	logit.AddDownstreamDurationAuto(ctx, "mysql", 12*time.Millisecond) // 自动生成 mysql_1
//	logit.InfoDuration(ctx, "request done")       // 自动追加 mysql_1、self 和 total 耗时
//	svc := logit.With(logit.Str("mod", "Order")) // 模块级子 Logger
//	svc.Error(ctx, "create failed", logit.Err(err))
//
// NewRequestScope 返回 context.Context，隔离父级普通字段、Meta 和计时，保留取消、
// 期限和命名 Logger 路由。只需隔离字段时用 NewContextScope。汇总时将当前的 ctx
// 传给 InfoDuration，派生上下文中的新起点或计时屏蔽同样生效。
// 自定义 Logger 收到独立的字段切片，字段值为浅拷贝。明确无需计时时可直接调用 Info。
//
// NewRequestScope 最多接收一个 LogID。省略时不继承或生成 ID，已有 ID 时使用
// logit.NewRequestScope(parent, id)。传入的 ID 原样写入 Meta，无需再调用 AddMeta。
// LogIDFromContext 只读取 Meta 中最后一个非空字符串 LogId，不读取普通字段或调用点字段。
// 若要复用已有字段并保留原计时状态，可在入口初始化字段并追加一个新的 ID。
//
//	ctx = logit.WithContext(ctx)
//	logit.AddMeta(ctx, logit.Str(logit.LogId, logit.NewLogID()))
//
// 在入口调用一次 NewRequestScope，内部直接传递 ctx，避免重置字段和计时。
// AddDownstreamDurationAuto 在启用计时时自动编号并记录下游耗时，
// 未启用时跳过登记。汇总在同一读锁内取得总耗时和已登记的下游记录，
// 建议等待相关下游完成后统一汇总一次。多条下游字段名共享当次汇总的字符串存储，
// 自定义 Logger 或 Encoder 若只长期保留个别键，可用 strings.Clone 复制。
//
// 长流可用 WithoutDuration 屏蔽父级计时，避免下游记录在整个流中累积。
// 每条消息独立记录字段和耗时。下面的流已有 LogID，循环外读取一次并显式传入。
//
//	streamCtx := logit.WithoutDuration(ctx)
//	id, _ := logit.LogIDFromContext(streamCtx)
//	for msg := range messages {
//		msgCtx := logit.NewRequestScope(streamCtx, id)
//		handleMessage(msgCtx, msg)
//		logit.InfoDuration(msgCtx, "message done")
//	}
//
// 按 context 选择命名 Logger(未注册时回退默认 Logger)：
//
//	logit.SetNamed("http", logit.MustNew(logit.OptWriter(logit.Stderr())))
//	httpCtx := logit.WithLoggerName(ctx, "http")
//	if logit.InfoEnabled(httpCtx) {
//	    logit.Output(httpCtx, logit.InfoLevel, 0, "request done")
//	}
//
// DebugEnabled/InfoEnabled/WarnEnabled/ErrorEnabled 按 ctx 选择 Logger；
// 任意级别可通过 LoggerFromContext(ctx).Enabled(level) 判断。
// 无 ctx 的 logit.With 始终基于默认 Logger。上例 Output 的 callDepth=0 指向其直接调用者。
//
// 统一记录下游调用时，可用 DownstreamFields 生成四个标准字段：
//
//	fields := logit.DownstreamFields("httpcall", "wechat", 12*time.Millisecond,
//	    map[string]any{"method": "POST", "status": 200})
//	logit.Info(ctx, "downstream call", fields...)
//
// 四个标准字段名也可通过普通字段构造器直接写入。
// 使用 JSONEncoder 时，调用方须保证 Any 中的 json.RawMessage（含嵌套字段）和自定义
// MarshalJSON 的输出是有效的 UTF-8 JSON。编码器不额外检查或修复这些原始字节。
//
// 构造专属实例(依赖注入 / 测试):
//
//	buf := &bytes.Buffer{}
//	logger := logit.MustNew(logit.OptWriter(logit.NewWriter(buf)))
//
// 生产落盘链路:
//
//	file, _ := rotatefile.New("/var/log/app/app.log") // 独立轮转包；要求绝对路径
//	rotated := logit.NewWriter(file)
//	logger := logit.MustNew(logit.OptDispatch(
//	    logit.Target{Levels: []logit.Level{logit.DebugLevel, logit.InfoLevel}, Writer: rotated},
//	))
//	defer logit.Close(logger) // 应用退出最后一步
//	_ = logit.SetMinLevel(logger, logit.InfoLevel) // 可在运行期原子调整
//
// OptDispatch 按 WriterKey 识别目标。同一级别重复指向相同 WriterKey 时只写一次，
// 指向不同 WriterKey 时 New 返回包含冲突级别的错误。
//
// 应用退出时，先停止接收新请求、等待后台任务结束并关闭其他组件，再关闭 Logger。
// 其他组件在收尾期间可能仍需记录日志，因此 logit.Close 应是资源关闭的最后一步。
//
// 多资源关闭时，可用 lifecycle.Stack 替代上例的 defer，按登记的逆序关闭：
//
//	var stack lifecycle.Stack
//	if err := stack.Register(func() error { return logit.Close(logger) }); err != nil {
//	    return err
//	}
//	if err := stack.Register(client.Close); err != nil { // client 由应用创建
//	    return err
//	}
//	// 停止业务入口并等待使用 client 的任务结束后：
//	return stack.Close() // 先关闭 client，最后关闭 logger
//
// 全局默认 Logger 初始为空操作 Logger；所有级别（含 Fatal）直接返回，不输出、不退出，
// 不校验输出字段或执行 Defer 回调；Enabled 始终为 false，With 仍为空操作，Close 返回 nil。
// 启动期用 SetDefault 显式启用；独立构造和显式注册的命名 Logger 不受默认配置影响。
// 初始化前取得的 Logger 或 With 子 Logger 保持空操作，需要输出时须重新获取。
// 启动时先配置默认或命名 Logger，再通过 Default、With 或 Named 获取并缓存模块 Logger。
// 后续 SetDefault 或命名注册不会更新已保存的空操作实例；包级 Info(ctx, ...) 等方法每次选择当前 Logger。
// 无论是否配置默认 Logger，调用 AddField、AddDebugField 或 AddMeta 前都必须初始化日志字段存储。
// panic 专用接口的语义也不受默认 Logger 是否配置影响。
// 测试可先用 Default 保存旧值,再用 SetDefault 替换并在结束时恢复。
// panic 专用 Logger 独立配置脱敏字段，不继承默认 Logger 的设置。例如：
//
//	logit.SetPanicLogger(logit.Stderr(), "password", "token")
//	defer logit.RecoverAndReport(ctx)
//
// 字段按名称精确匹配，不扫描 panic 文本或堆栈中的子串。
// panic 处理见 ReportPanic/RecoverAndReport；processStart 保存包初始化时的时间点，
// 输出时按当前 time.Local 格式化。应用必须在并发使用日志前完成默认时区设置。
package logit
