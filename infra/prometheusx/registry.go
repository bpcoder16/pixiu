package prometheusx

import (
	"errors"
	"fmt"
	"net/http"
	"reflect"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
)

// Config 配置单个注册表。零值启用 Go 和进程采集器，最多同时处理两次抓取。
type Config struct {
	// DisableGoRuntime 关闭 Go 运行时指标。
	DisableGoRuntime bool
	// DisableProcess 关闭当前进程指标。可采集的指标随平台和权限变化。
	DisableProcess bool
	// MaxRequestsInFlight 限制同时处理的抓取请求数。零值使用 2，负值无效。
	MaxRequestsInFlight int
}

// Registry 持有独立的指标集合和抓取 Handler。可并发使用，须通过 New 创建。
type Registry struct {
	registry *prometheus.Registry
	handler  http.Handler
}

// New 创建独立注册表，不使用 Prometheus 默认注册表，也不注册 HTTP 路由。
func New(cfg Config) (*Registry, error) {
	if cfg.MaxRequestsInFlight < 0 {
		return nil, fmt.Errorf("prometheusx: MaxRequestsInFlight must not be negative: %d", cfg.MaxRequestsInFlight)
	}
	if cfg.MaxRequestsInFlight == 0 {
		cfg.MaxRequestsInFlight = 2
	}

	reg := prometheus.NewRegistry()
	if !cfg.DisableGoRuntime {
		if err := reg.Register(collectors.NewGoCollector()); err != nil {
			return nil, fmt.Errorf("prometheusx: register Go collector: %w", err)
		}
	}
	if !cfg.DisableProcess {
		if err := reg.Register(collectors.NewProcessCollector(collectors.ProcessCollectorOpts{})); err != nil {
			return nil, fmt.Errorf("prometheusx: register process collector: %w", err)
		}
	}
	// promhttp 在 Handler 内维护并发名额，同一注册表的所有入口必须复用它。
	return &Registry{
		registry: reg,
		handler:  newHandler(reg, cfg),
	}, nil
}

// Register 登记一个非空采集器，原样返回 Prometheus 的注册错误。
// Describe 应稳定地提供完整描述符，出错时用 prometheus.NewInvalidDesc 报告。
// 未提供描述符的采集器按 unchecked 语义跳过重复检查，批量采集的限制见包文档。
func (r *Registry) Register(c prometheus.Collector) error {
	// Prometheus 在独立协程中调用 Describe，空指针或空 CollectorFunc 可能导致进程崩溃。
	v := reflect.ValueOf(c)
	kind := v.Kind()
	if c == nil || (kind == reflect.Pointer || kind == reflect.Func) && v.IsNil() {
		return errors.New("prometheusx: nil collector")
	}
	return r.registry.Register(c)
}

// Handler 返回仅导出本表指标的抓取处理器。抓取前请求已取消或并发超限时返回 HTTP 503。
// 采集失败时返回 HTTP 500，响应已开始时中断传输。
// 调用方负责指定访问路径和请求方法。
func (r *Registry) Handler() http.Handler {
	return r.handler
}
