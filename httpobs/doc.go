// Package httpobs 定义 HTTP 服务端与观察回调共用的请求结果，不依赖具体的路由框架。
//
// 例如，用同一个回调累计实际返回的 5xx 响应。示例需导入 context、sync/atomic
// 和 github.com/bpcoder16/pixiu/httpobs。
//
//	var serverErrors atomic.Uint64
//	var observe httpobs.Observer = func(_ context.Context, result httpobs.RequestResult) {
//	    if result.Status >= 500 && result.Status < 600 {
//	        serverErrors.Add(1)
//	    }
//	}
//
// 将 observe 传给 HTTP 适配器的观察选项，例如 ginx.Config.Observe。
// 响应可能在发生 panic 前就已提交，统计状态码和恢复次数时应分别读取 Status 和 Panicked。
// 按路由汇总时使用 Route，避免将客户端 IP 作为指标标签。
// 将 Method 用作指标标签时，建议将未知的 HTTP 方法统一归为 OTHER，限制标签取值数量。
package httpobs
