package httpobs

import (
	"context"
	"time"
)

// RequestResult 描述一次入站 HTTP 请求的处理结果。
type RequestResult struct {
	// Method 是请求方法，如 GET 或 POST。
	Method string

	// Route 是路由模板，如 /items/:id，未匹配时为 unmatched。
	Route string

	// Status 是响应状态码。因 http.ErrAbortHandler 中断且未提交响应时为 0。
	Status int

	// Bytes 是已写入的响应体字节数，不含响应头，未写入时为 0。
	Bytes int

	// ClientIP 是适配器根据连接对端和可信代理配置解析的客户端 IP。
	ClientIP string

	// Duration 是从进入请求观察逻辑到采集结果的耗时，不含后续日志和观察回调。
	Duration time.Duration

	// Panicked 表示恢复了普通 panic，不含 http.ErrAbortHandler。
	Panicked bool

	// Aborted 表示捕获到 http.ErrAbortHandler，普通的中间件短路不设置此标记。
	Aborted bool
}

// Observer 在请求结束时同步接收请求上下文和结果。回调须并发安全并快速完成。
type Observer func(context.Context, RequestResult)
