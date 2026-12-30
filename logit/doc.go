// Package logit 是 pixiu 的日志模块:门面与核心同包,零第三方依赖,性能优先。
//
// 日常使用(不需要轮转时只需 import logit 一个包):
//
//	logger := logit.MustNew(logit.OptWriter(logit.Stdout()))
//	logit.SetDefault(logger) // 显式启用默认日志
//	defer logit.Close(logger)
//	ctx := logit.NewRequestScope(context.Background(), logit.NewLogID())
//	logit.AddField(ctx, logit.Str("uid", "42")) // 请求级字段
//	logit.Info(ctx, "user login", logit.Int("uid", 42))
//	logit.AddDownstreamDurationAuto(ctx, "mysql", 12*time.Millisecond) // 自动生成 mysql_1
//	logit.InfoDuration(ctx, "request done")       // 自动追加 mysql_1、self 和 total 耗时
//	svc := logit.With(logit.Str("mod", "Order")) // 模块级子 Logger
//	svc.Error(ctx, "create failed", logit.Err(err))
//
// 每个独立请求或并发任务在入口调用一次 NewRequestScope，内部直接传递返回的 ctx。
// NewRequestScope(parent) 不继承父级日志字段和计时，也不生成 ID。
// 要沿用已有 ID，调用 NewRequestScope(parent, id)；最多传一个 ID，传入多个时仅使用
// 首个参数，多余参数会被忽略。只需隔离字段或重置计时，分别使用 NewContextScope 或
// NewDurationScope。
//
// WithContext 复用已有字段，WithStart 保留已有计时起点。
// WithContextLogID 每次调用都会追加新的 ID。LogIDFromContext 仅读取 meta 中最后
// 一个非空字符串 LogId，不从普通字段或调用点字段读取，不改变日志重复字段的输出规则。
//
// 基础功能模块可用 AddDownstreamDurationAuto 自动编号并记录下游耗时。
// ctx 未启用计时时跳过，不要求调用方额外初始化 context。
// 长流无需汇总整条流的耗时时，在入口调用 streamCtx := logit.WithoutDuration(ctx)。
// 后续使用 streamCtx 仍会共享日志字段，InfoDuration 只输出日志，不自动追加耗时。
// 单条消息需要独立字段和计时时，使用 logit.NewRequestScope(streamCtx, id)。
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
// 内置 Logger 在 Info 关闭或无对应 Writer 时跳过 InfoDuration 的耗时汇总，
// 仍会校验调用点保留字段。通过检查后立即取得下游记录和总耗时的快照，
// 前缀编码和字段求值期间新增的下游记录留到下次汇总。
// 构造字段前有昂贵计算时，可先用 Enabled 判断。
// 无 ctx 的 logit.With 始终基于默认 Logger。上例 Output 的 callDepth=0 指向其直接调用者。
//
// 内置 Logger 直接读取调用点字段。日志调用返回前，调用方不得修改传入的 fields 切片
// 及其元素，包括在 Defer 回调、Any 的自定义序列化方法和自定义 Encoder 中。
// 返回后可复用该切片。
//
// 内置 Logger 的 With 以及 AddField、AddDebugField、AddMeta 只浅拷贝 Field。
// 后续日志仍会读取 Any 引用的 map、切片或指针指向的对象，也可能并发执行同一个
// Defer 回调。调用方须保证这些对象和回调捕获的状态在使用期间只读，或自行同步读写。
//
// 统一记录下游调用时，可用 DownstreamFields 生成四个标准字段：
//
//	fields := logit.DownstreamFields("httpcall", "wechat", 12*time.Millisecond,
//	    map[string]any{"method": "POST", "status": 200})
//	logit.Info(ctx, "downstream call", fields...)
//
// 四个标准字段名也可通过普通字段构造器直接写入。
//
// 内置文本和 JSON 编码器写入 ts 和 Time 字段时，部分时区（如 America/New_York）
// 的某些日期需要反复推算夏令时偏移，编码可能慢于直接调用 time.Time.AppendFormat。
// 这是预期的性能退化，不影响时间戳的值和格式。实际业务遇到时，将按对应负载复现并优化。
//
// JSONEncoder 对 Str、Any 和下游详情统一按 encoding/json 的 SetEscapeHTML(false)
// 规则转义，保留 <、> 和 &。文本编码器的 Any 仍沿用 json.Marshal 的转义规则。
// 使用 JSONEncoder 时，调用方须保证 Any 中的 json.RawMessage（含嵌套字段）和自定义
// MarshalJSON 的输出是有效的 UTF-8 JSON。编码器不额外检查或修复这些原始字节。
//
// 内置 Logger 在脱敏后求值 Defer，内置文本和 JSON 编码器负责序列化 Any。
// 这两步发生 panic 时，仅将出错字段的值替换为 <panic in field>，其余字段照常输出。
// 传参前的求值（如直接调用 Err）、自定义编码器和 Writer 自身的 panic 仍由调用方处理。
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
// WithContext 前置约束及 panic 专用接口语义不受默认 Logger 是否配置影响。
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
