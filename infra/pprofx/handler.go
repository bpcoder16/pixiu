package pprofx

import (
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"runtime"
	"runtime/pprof"
	"runtime/trace"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

const prefix = "/debug/pprof/"

// Config 选择可访问的诊断端点。零值提供按需 CPU 采集、执行跟踪和三种快照。
// Mutex 和 Block 的进程级采样由所有者另行调用 StartSampling 开启。
type Config struct {
	// DisableCPU 关闭默认开放的 CPU 采样端点。默认采集 30 秒，最长 30 秒，另预留 3 秒写入。
	DisableCPU bool
	// DisableHeap 关闭查看存活堆对象的 heap 端点。默认开放，不改变内存采样率。
	DisableHeap bool
	// DisableAllocs 关闭查看累计内存分配的 allocs 端点。默认开放，不改变内存采样率。
	DisableAllocs bool
	// DisableGoroutine 关闭默认开放的协程快照端点。debug=2 会暂停业务协程并可能截断输出。
	DisableGoroutine bool
	// DisableTrace 关闭默认开放的执行跟踪端点。默认采集 1 秒，最多请求 5 秒，另预留 1 秒写入。
	DisableTrace bool
	// EnableMutex 开放 mutex 端点，默认关闭。调用 StartSampling 后平均每 10 次锁竞争采样一次。
	EnableMutex bool
	// EnableBlock 开放 block 端点，默认关闭。调用 StartSampling 后按 1 毫秒阻塞时间采样。
	EnableBlock bool
}

// StartSampling 按配置开启进程级锁竞争和阻塞采样，返回停机时调用的清理函数。
//
// Go 默认关闭 Mutex 和 Block 采样。对应的 HTTP 端点只导出运行时已记录的样本，
// 无法补采此前发生的事件，因此要在待观察的业务负载开始前开启采样。
// CPU 和 Trace 在收到请求后开始采集，Goroutine 读取当时的协程堆栈，
// Heap 和 Allocs 复用运行时已有的内存采样，均无需在此设置采样率。
//
//   - Mutex 按锁竞争事件次数采样。SetMutexProfileFraction(10) 表示平均每 10 次
//     锁竞争记录 1 次。未发生竞争的加锁操作不计入这个比例。
//   - Block 按阻塞时长采样。SetBlockProfileRate 的参数单位为纳秒，1 毫秒对应
//     1,000,000 纳秒。以 Go 1.27 的实现为例，阻塞 100 微秒的事件约有 10% 的概率
//     被记录，阻塞达到 1 毫秒的事件会被记录一次。一次长阻塞只产生一个样本。
//
// 开启后即使没有诊断请求也会持续采样。启用项须由一个调用方独占管理，禁止重叠启动。
// 清理函数可重复调用，首次调用时恢复原锁竞争采样率并关闭阻塞采样。
// Go 无法读取原阻塞采样率，因此只能从关闭状态接管。未启用项保留宿主已有设置。
func (c Config) StartSampling() func() {
	var previous int
	if c.EnableMutex {
		previous = runtime.SetMutexProfileFraction(10)
	}
	if c.EnableBlock {
		runtime.SetBlockProfileRate(int(time.Millisecond))
	}
	return sync.OnceFunc(func() {
		if c.EnableBlock {
			// Go 没有读取上一个阻塞采样率的 API，要求从关闭状态接管。
			runtime.SetBlockProfileRate(0)
		}
		if c.EnableMutex {
			runtime.SetMutexProfileFraction(previous)
		}
	})
}

// New 构造默认诊断 Handler，不启动监听或修改运行时设置。
func New() http.Handler {
	return NewWithConfig(Config{})
}

// NewWithConfig 构造独立的诊断 Handler。调用方应限制为可信访问，避免暴露进程堆栈。
func NewWithConfig(cfg Config) http.Handler {
	var h handler
	for _, item := range []struct {
		name    string
		enabled bool
	}{
		{"profile", !cfg.DisableCPU},
		{"heap", !cfg.DisableHeap},
		{"allocs", !cfg.DisableAllocs},
		{"goroutine", !cfg.DisableGoroutine},
		{"trace", !cfg.DisableTrace},
		{"mutex", cfg.EnableMutex},
		{"block", cfg.EnableBlock},
	} {
		if item.enabled {
			h = append(h, item.name)
		}
	}
	return h
}

type handler []string

// 所有实例共用一个采集名额，避免多个诊断请求叠加进程负载。
var capture sync.Mutex

func (h handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	name, ok := strings.CutPrefix(r.URL.Path, prefix)
	if !ok || name != "" && !slices.Contains(h, name) {
		http.NotFound(w, r)
		return
	}
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", "GET")
		serveError(w, "GET required", http.StatusMethodNotAllowed)
		return
	}
	if name == "" {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		for _, profile := range h {
			// 仅输出构造时选定的固定名称。
			if _, err := fmt.Fprintf(w, "<a href=%q>%s</a><br>\n", prefix+profile, profile); err != nil {
				return
			}
		}
		return
	}

	param, valid := parameter(name, r.URL.RawQuery)
	if !valid {
		serveError(w, "invalid profiling parameters", http.StatusBadRequest)
		return
	}
	// 采集前跳过已取消的请求，显式返回 503 以免 net/http 补发空的 200 响应。
	if r.Context().Err() != nil {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	if !capture.TryLock() {
		serveError(w, "profiling in progress", http.StatusTooManyRequests)
		return
	}
	defer capture.Unlock()

	w.Header().Set("Content-Type", "application/octet-stream")
	switch name {
	case "profile", "trace":
		timed(w, r, name, time.Duration(param)*time.Second)
	default:
		if param > 0 {
			w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		}
		if err := pprof.Lookup(name).WriteTo(w, param); err != nil {
			// 二进制响应可能已经写出，不再拼接错误文本。
			panic(http.ErrAbortHandler)
		}
	}
}

// go tool pprof 通过该响应头识别并展示纯文本错误详情。
func serveError(w http.ResponseWriter, message string, status int) {
	w.Header().Set("X-Go-Pprof", "1")
	http.Error(w, message, status)
}

// 每个端点只接受一个参数，拒绝重复键、强制 GC 和无界时长。
func parameter(name, raw string) (int, bool) {
	key, def, minValue, maxValue := "debug", 0, 0, 1
	switch name {
	case "profile":
		key, def, minValue, maxValue = "seconds", 30, 1, 30
	case "trace":
		key, def, minValue, maxValue = "seconds", 1, 1, 5
	case "goroutine":
		maxValue = 2
	}
	if raw == "" {
		return def, true
	}
	values, err := url.ParseQuery(raw)
	if err != nil || len(values) != 1 || len(values[key]) != 1 {
		return 0, false
	}
	n, err := strconv.Atoi(values.Get(key))
	return n, err == nil && n >= minValue && n <= maxValue
}

// setCaptureWriteDeadline 限制采集和写入的总时长，避免慢客户端长期占用唯一的采集名额。
// ResponseController 无法读取连接上已有的写入期限。宿主若要求更早截止，
// 应通过请求 Context 的 Deadline 传入，否则中间件单独设置的写入期限可能被覆盖。
func setCaptureWriteDeadline(w http.ResponseWriter, r *http.Request, timeout time.Duration) error {
	now := time.Now()
	deadline := now.Add(timeout)
	if d, ok := r.Context().Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	// WriteTimeout 是配置时长，无法反映已用时间。配置时长不超过剩余时间时保留原期限。
	srv, _ := r.Context().Value(http.ServerContextKey).(*http.Server)
	if srv != nil && srv.WriteTimeout > 0 && srv.WriteTimeout <= deadline.Sub(now) {
		return nil
	}
	return http.NewResponseController(w).SetWriteDeadline(deadline)
}

func timed(w http.ResponseWriter, r *http.Request, name string, duration time.Duration) {
	// CPU 停采后还需生成、压缩并写出样本，预留 3 秒。Trace 边采边写，预留 1 秒收尾。
	// 预留时间只用于设置写入期限，采集计时仍使用请求时长。
	start, stop := pprof.StartCPUProfile, pprof.StopCPUProfile
	writeTimeout := duration + 3*time.Second
	if name == "trace" {
		start, stop = trace.Start, trace.Stop
		writeTimeout = duration + time.Second
	}
	if err := setCaptureWriteDeadline(w, r, writeTimeout); err != nil && !errors.Is(err, http.ErrNotSupported) {
		serveError(w, "cannot set "+name+" write deadline", http.StatusInternalServerError)
		return
	}
	if err := start(w); err != nil {
		// 其他组件可能已启动进程采集，不能调用 Stop 结束它的会话。
		serveError(w, "profiling in progress", http.StatusTooManyRequests)
		return
	}
	defer stop()
	select {
	case <-time.After(duration):
	case <-r.Context().Done():
	}
}
