package clickhousex

import (
	"context"
	"crypto/tls"
	"database/sql"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	gormcore "github.com/bpcoder16/pixiu/infra/internal/gorm"
	gormclickhouse "gorm.io/driver/clickhouse"
	"gorm.io/gorm"
)

// Pool 配置所有节点共享的连接池。零值分别采用 100、min(10, MaxOpenConns)、
// 3 分钟和 1 分钟；负值无效，空闲数不能超过打开数。
type Pool = gormcore.PoolConfig

// Node 表示一个可供驱动建连的 ClickHouse 地址。
type Node struct {
	// Host 是必填的主机名或 IP 地址，不包含端口。
	Host string
	// Port 是服务端端口，零值时原生协议使用 9000，HTTP 使用 8123；TLS 端口应显式设置。
	Port int
}

// ConnOpenStrategy 指定新建连接时驱动选择节点的策略。
type ConnOpenStrategy string

const (
	// ConnOpenRoundRobin 是默认策略。每次新建连接时轮换起始节点，失败后循环尝试其余节点。
	ConnOpenRoundRobin ConnOpenStrategy = "round_robin"
	// ConnOpenInOrder 每次新建连接都从首个节点开始，失败后按配置顺序尝试后续节点。
	ConnOpenInOrder ConnOpenStrategy = "in_order"
	// ConnOpenRandom 每次新建连接时随机选择起点，失败后按配置顺序循环尝试其余地址。
	ConnOpenRandom ConnOpenStrategy = "random"
)

// Config 配置一个逻辑 ClickHouse 数据库，所有节点共用认证、协议和池参数。
type Config struct {
	// Name 是必填的逻辑库名，用作日志中的下游标识。
	Name string
	// Nodes 至少包含一个地址，各节点应能处理相同的读写请求。
	Nodes []Node
	// ConnOpenStrategy 默认轮换建连起点，复用连接时不会重新选择节点。
	ConnOpenStrategy ConnOpenStrategy
	// InitTimeout 限制初始化时所有节点建连和验活的总耗时，零值默认 10 秒。
	InitTimeout time.Duration
	// Database 是必填的数据库名。
	Database string
	// Username 是必填的数据库用户名。
	Username string
	// Password 是连接密码，可以为空；调用方不要将其写入日志。
	Password string
	// Protocol 零值为原生 TCP，也可设置为 clickhouse.HTTP。
	Protocol clickhouse.Protocol
	// TLS 非 nil 时启用 TLS。调用方应配置证书验证，创建客户端后不得修改此配置。
	TLS *tls.Config
	// DialTimeout 限制单次拨号，零值沿用驱动默认的 30 秒。
	DialTimeout time.Duration
	// ReadTimeout 控制原生协议读取或 HTTP 等待响应头的超时，零值默认 300 秒。
	// 整次操作的期限由调用方通过 ctx 设置。
	ReadTimeout time.Duration
	// Settings 透传至官方驱动；创建客户端后不得修改。
	Settings clickhouse.Settings
	// Compression 指定驱动压缩选项；创建客户端后不得修改。
	Compression *clickhouse.Compression
	// Pool 是共享连接池配置，零值使用 Pool 的默认值。
	Pool Pool
	// SlowThreshold 零值为 200 毫秒，严格超过时记录 Warn。
	SlowThreshold time.Duration
	// LogSQL 控制普通查询的 Info 日志，不影响慢查询和错误日志。
	// 查询日志仍受 GORM 和 logit 的日志级别过滤。
	LogSQL bool
	// InterpolateSQL 开启后会在诊断 SQL 中展开参数，可能记录业务数据。
	InterpolateSQL bool
}

// Client 持有一个 GORM 实例和所有节点共享的连接池，支持并发获取会话。
// 零值不可用。通过 New、NewNamed 或 NewDefault 创建，复用返回的指针，不要复制 Client 值。
// 所有使用方结束后，New 创建的实例由创建者调用 Close，命名和默认实例由 CloseAll 统一关闭。
type Client struct {
	db       *gorm.DB
	pool     *sql.DB
	close    sync.Once
	closeErr error
}

type preparedConfig struct {
	options clickhouse.Options
	pool    Pool
}

// New 创建独立客户端，在 InitTimeout 内完成一次连接池验活。
// 调用方使用完毕后须调用 Close。
func New(cfg Config) (*Client, error) {
	if strings.TrimSpace(cfg.Name) == "" {
		return nil, errors.New("clickhousex: empty database name")
	}
	if cfg.InitTimeout < 0 {
		return nil, errors.New("clickhousex: negative initialization timeout")
	}
	if cfg.InitTimeout == 0 {
		cfg.InitTimeout = 10 * time.Second
	}
	if cfg.SlowThreshold < 0 {
		return nil, errors.New("clickhousex: negative slow threshold")
	}
	if cfg.SlowThreshold == 0 {
		cfg.SlowThreshold = 200 * time.Millisecond
	}

	prepared, err := prepare(cfg)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), cfg.InitTimeout)
	defer cancel()
	connector := clickhouse.Connector(&prepared.options)
	if prepared.options.Protocol == clickhouse.Native {
		connector = nativeConnector{Connector: connector, options: prepared.options}
	}
	sqlDB := sql.OpenDB(batchConnector{Connector: connector})
	if err = gormcore.ConfigureAndPing(ctx, sqlDB, prepared.pool); err != nil {
		return nil, fmt.Errorf("clickhousex: ping: %w", err)
	}

	// 跳过方言版本探测，初始化只执行驱动连接与验活。
	// 保留默认事务：方言通过 Prepare/Exec 追加批次，驱动在 Commit 时才发送。
	db, err := gormcore.Open(sqlDB, gormclickhouse.New(gormclickhouse.Config{
		Conn:                      sqlDB,
		SkipInitializeWithVersion: true,
	}), newTraceLogger(cfg))
	if err != nil {
		return nil, fmt.Errorf("clickhousex: initialize: %w", err)
	}
	// 当前方言在 DryRun 下仍会准备插入批次，须在默认事务借用连接前拦截。
	err = db.Callback().Create().Before("gorm:begin_transaction").Register("pixiu:reject_dry_run_create", func(tx *gorm.DB) {
		if tx.DryRun && tx.Error == nil {
			tx.AddError(gorm.ErrDryRunModeUnsupported)
		}
	})
	if err != nil {
		_ = sqlDB.Close()
		return nil, fmt.Errorf("clickhousex: register dry run guard: %w", err)
	}
	return &Client{
		db:   db,
		pool: sqlDB,
	}, nil
}

func prepare(cfg Config) (preparedConfig, error) {
	if len(cfg.Nodes) == 0 {
		return preparedConfig{}, errors.New("clickhousex: at least one node is required")
	}
	if strings.TrimSpace(cfg.Database) == "" || strings.TrimSpace(cfg.Username) == "" {
		return preparedConfig{}, errors.New("clickhousex: database and username are required")
	}
	if cfg.DialTimeout < 0 || cfg.ReadTimeout < 0 {
		return preparedConfig{}, errors.New("clickhousex: negative timeout")
	}
	var defaultPort int
	switch cfg.Protocol {
	case clickhouse.Native:
		defaultPort = 9000
	case clickhouse.HTTP:
		defaultPort = 8123
	default:
		return preparedConfig{}, errors.New("clickhousex: invalid protocol")
	}
	var strategy clickhouse.ConnOpenStrategy
	switch cfg.ConnOpenStrategy {
	case "", ConnOpenRoundRobin:
		strategy = clickhouse.ConnOpenRoundRobin
	case ConnOpenInOrder:
		strategy = clickhouse.ConnOpenInOrder
	case ConnOpenRandom:
		strategy = clickhouse.ConnOpenRandom
	default:
		return preparedConfig{}, errors.New("clickhousex: invalid connection strategy")
	}

	addresses := make([]string, len(cfg.Nodes))
	for i, node := range cfg.Nodes {
		if strings.TrimSpace(node.Host) == "" {
			return preparedConfig{}, fmt.Errorf("clickhousex: node %d requires host", i+1)
		}
		if node.Port < 0 || node.Port > 65535 {
			return preparedConfig{}, fmt.Errorf("clickhousex: node %d has invalid port", i+1)
		}
		if node.Port == 0 {
			node.Port = defaultPort
		}
		addresses[i] = net.JoinHostPort(node.Host, strconv.Itoa(node.Port))
	}
	pool, err := normalizePool(cfg.Pool)
	if err != nil {
		return preparedConfig{}, fmt.Errorf("clickhousex: %w", err)
	}
	options := clickhouse.Options{
		Protocol:         cfg.Protocol,
		Addr:             addresses,
		ConnOpenStrategy: strategy,
		Auth: clickhouse.Auth{
			Database: cfg.Database,
			Username: cfg.Username,
			Password: cfg.Password,
		},
		TLS:         cfg.TLS,
		DialTimeout: cfg.DialTimeout,
		ReadTimeout: cfg.ReadTimeout,
		Settings:    cfg.Settings,
		Compression: cfg.Compression,
	}
	// Native 在 Prepare 时也检查连接年龄，只放宽驱动默认的 1 小时上限，较短寿命交给连接池。
	if cfg.Protocol == clickhouse.Native && pool.ConnMaxLifetime > time.Hour {
		options.ConnMaxLifetime = pool.ConnMaxLifetime
	}
	return preparedConfig{
		options: options,
		pool:    pool,
	}, nil
}

func normalizePool(pool Pool) (Pool, error) {
	return gormcore.NormalizePool(pool, Pool{
		MaxOpenConns:    100,
		MaxIdleConns:    10,
		ConnMaxLifetime: 3 * time.Minute,
		ConnMaxIdleTime: time.Minute,
	})
}

// DB 返回绑定当前请求 ctx 的 GORM 会话，读写共用连接池。传入 nil 会 panic。
// 每次独立操作应重新获取会话，不要跨请求复用查询链。
// 同一事务只能准备一个插入批次，跨批写入请使用 [Client.CreateInBatches]。
func (c *Client) DB(ctx context.Context) *gorm.DB {
	if ctx == nil {
		panic("clickhousex: nil context")
	}
	return c.db.WithContext(ctx)
}

// Close 关闭连接池，重复调用返回首次关闭结果。
func (c *Client) Close() error {
	c.close.Do(func() {
		c.closeErr = c.pool.Close()
	})
	return c.closeErr
}
