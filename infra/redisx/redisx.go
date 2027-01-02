package redisx

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

// Config 配置一个单机 Redis 目标及其命令日志。
type Config struct {
	Name    string
	Options redis.Options
	// SlowThreshold 是慢命令阈值；零值默认 200 毫秒，负数无效。
	SlowThreshold time.Duration
	// LogCommands 控制是否记录正常命令的 Info 日志。
	LogCommands bool
	// OmitLogArgs 使本实例的命令结果日志省略 args 字段，适用于单命令、Pipeline 和 TxPipeline。
	// 零值保留完整请求参数，可能包含 key、值和凭据。
	OmitLogArgs bool
}

// Client 持有一个可并发使用的 Redis 客户端。
// 零值不可用。复用 New、NewNamed 或 NewDefault 返回的指针，不要复制 Client 值。
type Client struct {
	redis    *redis.Client
	close    sync.Once
	closeErr error
}

type startupPingKey struct{}

// New 创建独立客户端并验活。初始化超时和重试由 Config.Options 控制，不另设总期限。
// New 在建连前校验连接池大小，并在 Options 副本上启用 ContextTimeoutEnabled。
// 客户端由调用方显式 Close，初始化失败时自动关闭已创建的客户端。
func New(cfg Config) (*Client, error) {
	if strings.TrimSpace(cfg.Name) == "" {
		return nil, errors.New("redisx: empty name")
	}
	if strings.TrimSpace(cfg.Options.Addr) == "" {
		return nil, errors.New("redisx: empty address")
	}
	if cfg.SlowThreshold < 0 {
		return nil, errors.New("redisx: negative slow threshold")
	}
	if err := validatePool(cfg.Options); err != nil {
		return nil, err
	}
	if cfg.SlowThreshold == 0 {
		cfg.SlowThreshold = 200 * time.Millisecond
	}

	options := cfg.Options
	options.ContextTimeoutEnabled = true
	rdb := redis.NewClient(&options)
	rdb.AddHook(newLoggerHook(&cfg))
	c := &Client{redis: rdb}
	// 初始化 Ping 的失败交给 New 调用方统一记录，避免同一启动错误重复入日志。
	pingCtx := context.WithValue(context.Background(), startupPingKey{}, true)
	if err := rdb.Ping(pingCtx).Err(); err != nil {
		return nil, fmt.Errorf("redisx: ping %q: %w", cfg.Name, errors.Join(err, c.Close()))
	}
	return c, nil
}

func validatePool(options redis.Options) error {
	for _, setting := range []struct {
		name  string
		value int
	}{
		{"PoolSize", options.PoolSize},
		{"MinIdleConns", options.MinIdleConns},
		{"MaxIdleConns", options.MaxIdleConns},
		{"MaxActiveConns", options.MaxActiveConns},
	} {
		if setting.value < 0 || setting.value > math.MaxInt32 {
			return fmt.Errorf("redisx: invalid %s", setting.name)
		}
	}
	// Pipeline 参数允许负值。关闭独立池后，驱动忽略其最小空闲连接数。
	if options.PipelinePoolSize > math.MaxInt32 {
		return errors.New("redisx: invalid PipelinePoolSize")
	}
	if options.PipelinePoolSize >= 0 && options.PipelineMinIdleConns > math.MaxInt32 {
		return errors.New("redisx: invalid PipelineMinIdleConns")
	}
	return nil
}

// Client 返回底层客户端，运行期不得修改配置与 Hook。
// 它与 WithTimeout 返回的客户端共享连接池，调用方不得单独关闭其中任何一个。
// 通过 Conn、EphemeralConn 或 Subscribe 等方法取得的连接或订阅句柄由调用方关闭。
func (c *Client) Client() *redis.Client { return c.redis }

// Close 关闭独立客户端的连接池，重复调用返回首次关闭结果。命名和默认客户端由 CloseAll 统一关闭。
func (c *Client) Close() error {
	c.close.Do(func() { c.closeErr = c.redis.Close() })
	return c.closeErr
}
