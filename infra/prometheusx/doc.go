// Package prometheusx 提供独立的 Prometheus 指标注册表和抓取 Handler。
// 每次 New 创建一个实例，默认采集 Go 运行时和当前进程指标，不合并默认注册表。
// 宿主负责路由、监听、访问控制和停机。建议只向监控端开放指标路由。
// 宿主应设置有效的 HTTP 写入超时（如 http.Server.WriteTimeout），
// 避免慢客户端长期占用抓取名额。
//
// # 注册与抓取
//
// 启动时将各模块的采集器登记到同一个实例。下面的函数需要导入 net/http、
// github.com/prometheus/client_golang/prometheus 和 github.com/bpcoder16/pixiu/infra/prometheusx。
//
//	func setupMetrics(mux *http.ServeMux) (prometheus.Counter, error) {
//		r, err := prometheusx.New(prometheusx.Config{})
//		if err != nil {
//			return nil, err
//		}
//		jobs := prometheus.NewCounter(prometheus.CounterOpts{
//			Name: "jobs_completed_total",
//			Help: "Number of completed jobs.",
//		})
//		if err := r.Register(jobs); err != nil {
//			return nil, err
//		}
//		mux.Handle("GET /metrics", r.Handler())
//		return jobs, nil
//	}
//
// 任务完成时调用返回的计数器的 Inc 方法。注册表隔离的是采集器集合，
// 如果两个实例登记同一个计数器，抓取到的仍是同一份计数。
// Handler 默认协商响应压缩。若外层中间件接管压缩，应避免重复压缩，
// 并确保错误响应的编码与外层设置的 Content-Encoding 一致。
//
// # 自定义采集器
//
// 优先使用 Prometheus 提供的 Counter、Gauge、Histogram 及其 Vec 类型。
// 自定义采集器应支持并发，抓取时尽量读取已有计数或快照。Describe 应稳定地
// 提供所有可能输出的指标描述符。描述符错误用 prometheus.NewInvalidDesc 报告，
// 采集错误用 prometheus.NewInvalidMetric 报告。
//
// Describe、Collect、Metric.Write 和取值回调均应避免 panic。Prometheus 在独立
// 协程中调用 Describe，使用 prometheus.CollectorFunc 时注册阶段也会执行采集函数。
// 这些协程和采集器自行启动的协程发生 panic 时，抓取 Handler 无法恢复。
//
// 未提供描述符的采集器属于 unchecked。使用 client_golang v1.25.0 时，若此类
// 采集器正在批量发送样本，同一注册表中任一指标的 Metric.Write（包括 GaugeFunc
// 的取值回调）发生 panic 都可能导致抓取永久阻塞。批量采集应提供完整描述符。
//
// # 抓取失败与取消
//
// Handler 尽力恢复抓取阶段的 panic。响应提交前捕获的采集错误返回 HTTP 500
// 和固定文本 “metrics collection failed”。流式响应开始后无法改写状态码，
// 写出失败时通过 http.ErrAbortHandler 中断传输。外层 Recovery 中间件捕获
// http.ErrAbortHandler 时须原样重新抛出，否则客户端可能将不完整的指标响应视为成功。
//
// 抓取失败时用请求的 Context 通过 logit 记录 Error 级别的 PrometheusScrapeFailed，
// err 字段可能含内部信息或堆栈。
// 注册错误、抓取前取消和并发超限不记录抓取失败日志。
//
// 自定义采集器和响应写入器返回的错误必须能安全调用 Error()。
// 宿主提供的日志字段回调、编码器和写入器不得 panic。若记录日志时发生 panic，
// 本次日志可能缺失，Handler 仍会返回 HTTP 500 或中断已开始的响应。
//
// 抓取前已取消的请求返回 HTTP 503，响应正文为空，不占用抓取名额。
// 写入超时或请求取消均不能强制中止正在执行的 Collect。
package prometheusx
