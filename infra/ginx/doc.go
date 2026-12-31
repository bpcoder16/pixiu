// Package ginx 提供独立 Gin Engine、请求日志和 Recovery。
//
// 以下示例需导入 github.com/gin-gonic/gin 和 github.com/bpcoder16/pixiu/infra/ginx：
//
//	// 请求和响应详情默认关闭，可按需开启 LogRequestInfo 或 LogResponseInfo。
//	router, err := ginx.New(ginx.Config{
//		TrustedProxies: []string{"127.0.0.1"},
//	})
//	if err != nil {
//		return err
//	}
//	router.POST("/items", func(c *gin.Context) {
//		// 使用 c.Request.Context() 传递日志与取消;绑定错误由业务映射响应。
//		c.Status(204)
//	})
//	// router 实现 http.Handler,交给应用选用的 HTTP 服务端。
//
// 可选跨域策略通过 Engine 级中间件接入，在注册路由前安装。以下示例仅向指定前端开放 /items：
//
//	cors, err := ginx.NewCORS(ginx.CORSRule{
//		PathPrefix:   "/items",
//		AllowOrigins: []string{"https://web.example.com"},
//		AllowMethods: []string{"POST"},
//		AllowHeaders: []string{"Authorization", "Content-Type"},
//	})
//	if err != nil {
//		return err
//	}
//	router, err := ginx.New(ginx.Config{
//		Middlewares: []gin.HandlerFunc{cors},
//	})
//	if err != nil {
//		return err
//	}
//
// New 不修改 Gin 全局模式或 Validator,不自动注册管理端点。
// 默认开启 ContextWithFallback,兼容直接传 c 时透传请求的取消、deadline 与日志上下文。
// 业务仍推荐使用 c.Request.Context(),不要将可复用的 *gin.Context 交给后台任务。
// 默认关闭自动重定向,尾斜杠不匹配按 404 处理;默认 404/405 在结果采集前写出完整正文。
// 需要可观测的重定向时可在显式路由中调用 c.Redirect。
// 自行重新开启 Gin 自动重定向会绕过内置中间件,不产生访问日志、Observe 或日志 ID 响应头。
// 通过 TraceHeader(PIXIU-Log-Id)接收并回写日志 ID;非空值原样使用,缺失或为空时生成。
// 服务间接口可设置 Config.RequireLogID；缺少该请求头、值为空或仅含空白时，返回 HTTP 400 并跳过业务处理。
// 若 Gin 收到的日志 ID 仅含空白，响应头和访问日志仍保留该值。
// 与 RequireLogID 联用时，须通过 Config.Middlewares 注册 NewCORS，建议放在首位。
// NewCORS 接管的预检和 RegisterOpenAPI 注册的文档请求可省略日志 ID。
// 正式请求、普通 OPTIONS 和未被接管的预检仍须校验。
// 浏览器要在正式请求中发送日志 ID，规则的 AllowHeaders 须包含 TraceHeader。
// 鉴权和限流建议放在业务路由组。router.Use 注册的全局鉴权也会应用于随后在根组注册的 OpenAPI 路由。
// 每个请求在读取或生成日志 ID 后开始独立计时，父 context 和其他请求的下游耗时分别汇总。
// 访问日志统一使用 logit.InfoDuration,不随状态码改变 Info 级别。
// route 为路由模板，未匹配时为 unmatched。path 记录进入观察中间件时的 URL.EscapedPath()，
// 不含查询串，关闭详情时仍记录。路径参数不自动脱敏，请避免通过路径传递凭证。
// LogRequestInfo、LogResponseInfo 默认关闭,分别追加 request_info、response_info 详情;
// DisableAccessLog 为 true 时两者均不生效,Observe 回调和独立 panic 错误日志不受影响。
// Config.Observe 可直接接收 httpobs.Observer。ginx.RequestResult 是 httpobs.RequestResult 的别名。
// 使用 Engine.HandleContext 内部转发会再次进入观察中间件，同一请求可能多次触发 Observe、
// 重复记录访问日志和请求指标。若每个入站请求只应统计一次，建议由不同路由直接复用业务处理逻辑。
// 未设置回调且在入口已确定不记录访问日志时，跳过响应 Writer 包装和结果采集，
// 仍保留请求日志作用域和异常恢复。
// 进入观察中间件时请求 Logger 未启用 Info,本次访问日志及详情采集均关闭,中途开启不补记。
// 入口允许记录时,输出仍遵循请求结束时 Logger 的 Info 级别过滤。
// 请求详情包含 method、Header、body;响应详情包含 Header、body。
// 正文不截断、不脱敏;UTF-8 文本直接记录,二进制以 Base64 记录并标明 body_encoding。
// 请求正文在业务中间件之前完整预读并还原,读取失败会记录 body_error 并向业务保留原错误。
// 响应正文随写出复制,保留 Flush;Header 记录应用提交的快照,不承诺包含传输层自动添加的值。
// 当前不提供正文日志采集上限。大文件上传、下载或流式接口建议关闭对应的详情日志。
// 请求体大小与读取期限由应用约束。若需在预读前限制请求体大小，应在 Gin 外层的 HTTP Handler 设置限制。
//
// 可在启动阶段显式登记忽略访问日志、两侧详情采集及 Observe 的路由，示例还需导入 net/http：
//
//	ginx.RegisterIgnoredRoute(&router.RouterGroup, http.MethodGet, "/assets/app.js", func(c *gin.Context) {
//		c.Data(http.StatusOK, "application/javascript; charset=utf-8", []byte("console.log('ready');"))
//	})
//
// 匹配沿用 Gin 的方法、路由模板和组前缀，仅影响本次登记的路由；不按后缀或响应状态推断。
// RegisterIgnoredRoute 不豁免 Config.RequireLogID 校验。无法携带日志 ID 的健康探针可使用独立管理端口。
// 请求日志作用域、原组和业务中间件、Recovery 及独立 panic 日志仍执行；未匹配的 404/405 仍正常观察。
// 不增加配置文件字段；与其他 Gin 路由一样，服务开始处理请求后不再注册。
//
// 使用 -tags=with_openapi 构建时，调用方可显式注册 OpenAPI 文档与 Stoplight Elements。
// 将生成文档包的匿名导入放在带相同标签的 Go 文件中，使普通构建排除 Swag 依赖和页面资源。
// 普通构建中显式调用 RegisterOpenAPI 将返回缺少构建标签的错误。
// 以下示例在文档构建中注册默认模块。
//
//	if err := ginx.RegisterOpenAPI(&router.RouterGroup); err != nil {
//		return err
//	}
//
// 不传模块时，根路由组提供 /docs，页面读取默认实例的 /openapi/doc.json。
// 需要多个模块时，传入命名文档（由 swag init --instanceName 生成）：
//
//	if err := ginx.RegisterOpenAPI(&router.RouterGroup,
//		ginx.OpenAPIModule{Name: "app", Title: "App"},
//		ginx.OpenAPIModule{Name: "admin", Title: "Admin"},
//	); err != nil {
//		return err
//	}
//
// 模块模式提供 /openapi/<Name>.json、/docs/<Name> 和顶部切换导航，/docs 展示首个模块。
// 模块名非空且只允许 ASCII 字母、数字、下划线和连字符，名称重复时返回错误。
// Title 为空时使用 Name；页面文字和链接均按 HTML 转义。
// Elements 资源及加载脚本位于 /docs/assets/ 下的 web-components.min.js、styles.min.css 和 openapi.js。
// 文档页面使用内联图标，不占用宿主的 /favicon.ico 路由。
// 不注册旧 /elements 路径，也不提供重定向。
// Elements 使用 hash 导航，刷新详情页不需要服务端路径回退。
// 可使用 router.Group("/internal") 等静态前缀，由组中间件负责访问控制。
// 文档与资源 URL 在注册时生成，不会替换 :tenant 等路径参数。
// 全部模块通过校验且读取成功后才注册路由，文档缺失时返回错误且不添加路由；生成物须由应用自行维护。
// 文档内容在注册路由时固定，应用须在此之前完成文档元信息设置。
// 页面按浏览器获取文档的地址补齐 Swagger 2.0 缺省的 host/schemes，保留 basePath 与显式配置；
// 页面还将 Swagger 2.0 的 formData/file 参数适配为 string/binary，启用文件选择控件；
// 覆盖操作级、路径级及根级公共参数定义，保留 consumes、必填标记和文档内引用。
// 上传接口继续使用 @Accept mpfd 和 @Param file formData file true "上传文件"。
// JSON 端点仍返回原始文档，补齐及文件适配仅影响页面内的副本；OpenAPI 3 保持原样，外部引用文件不做适配。
// Elements 的静态资源均内嵌，不依赖运行时 CDN。
// Elements 沿用上游默认认证持久化，会在浏览器 localStorage 保存并恢复认证输入。
// Swagger 2.0 的 Authorization apiKey 方案可用扩展 x-pixiu-bearer: true（也接受字符串 "true"）启用前缀补齐。
// Swag 对应注释为 @x-pixiu-bearer true；仅影响本项目 Elements 的调试请求与代码示例。
// 输入纯 Token 或完整 Bearer Header 均可，空输入不发送 Authorization；其他 API Key 保持原样。
// RegisterOpenAPI 主动将全部文档 GET 路由登记为忽略访问日志、详情及 Observe。
// 包括页面、首页别名、JSON 端点和内嵌静态资源；保留请求作用域、组中间件及 Recovery。
package ginx
