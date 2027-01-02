package sqlitex

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	gormcore "github.com/bpcoder16/pixiu/infra/internal/gorm"
	gormsqlite "gorm.io/driver/sqlite"
	"gorm.io/gorm"
)

// JournalMode 是 SQLite 日志模式；非空值由驱动校验，空值沿用 DSN 或驱动默认值。
type JournalMode string

const (
	JournalModeDelete   JournalMode = "DELETE"
	JournalModeTruncate JournalMode = "TRUNCATE"
	JournalModePersist  JournalMode = "PERSIST"
	JournalModeMemory   JournalMode = "MEMORY"
	JournalModeWAL      JournalMode = "WAL"
	JournalModeOff      JournalMode = "OFF"
)

// SynchronousMode 是 SQLite 同步级别；非空值由驱动校验，空值沿用 DSN 或驱动默认值。
type SynchronousMode string

const (
	SynchronousOff    SynchronousMode = "OFF"
	SynchronousNormal SynchronousMode = "NORMAL"
	SynchronousFull   SynchronousMode = "FULL"
	SynchronousExtra  SynchronousMode = "EXTRA"
)

// Pool 配置 SQLite 连接池。打开数和空闲数零值默认 1；连接寿命与空闲时间
// 零值不主动回收。负值无效，空闲数不能超过打开数。
type Pool = gormcore.PoolConfig

// Config 配置一个逻辑 SQLite 数据库及其日志行为。
type Config struct {
	// Name 是必填的逻辑库名，用作日志中的下游标识。
	Name string
	// DSN 是必填的 SQLite 文件路径或驱动连接字符串，普通文件名不能全为空白。
	// file: URI 中首个字面 # 及其后内容会被忽略。
	// 显式配置项优先于同名 DSN 参数，重复的 mode、cache、vfs 参数无效。
	DSN string
	// JournalMode 设置 SQLite 日志模式；空值沿用 DSN 或驱动默认值。
	JournalMode JournalMode
	// BusyTimeout 设置锁等待时间，须为 0～2147483647 的整数毫秒。非零时覆盖 DSN。
	// 零值时先取 DSN 中的 _timeout，缺失时再取 _busy_timeout。
	// 参数缺失或值为空时沿用驱动默认值，显式传入 0 可关闭锁等待。
	// 等待写锁时，驱动可能在请求 context 到期后才返回。
	BusyTimeout time.Duration
	// Synchronous 设置同步级别；空值沿用 DSN 或驱动默认值。
	Synchronous SynchronousMode
	// ForeignKeys 设置是否启用外键，nil 沿用 DSN 或驱动默认值。依赖外键约束时应显式启用。
	ForeignKeys *bool
	// Pool 配置连接池；私有内存库只能使用一个打开连接，内存库不能设置回收时间。
	Pool Pool
	// SlowThreshold 是慢查询阈值，零值默认 200 毫秒，负值无效。
	// 查询无错误且耗时严格超过阈值时记录 Warn。
	SlowThreshold time.Duration
	// LogSQL 控制普通查询的 Info 日志，不影响慢查询和错误日志。
	// 查询日志仍受 GORM 和 logit 的日志级别过滤。
	LogSQL bool
	// InterpolateSQL 默认关闭，日志中的 SQL 保留占位符。开启后可能记录业务数据。
	InterpolateSQL bool
}

// Client 管理 SQLite 连接池，支持并发获取独立的 GORM 会话。
// 零值不可用。复用 New、NewNamed 或 NewDefault 返回的指针，不要复制 Client 值。
// 所有使用方结束后，独立客户端由创建者调用 Close，命名和默认客户端由应用统一调用 CloseAll。
type Client struct {
	db       *gorm.DB
	pool     *sql.DB
	close    sync.Once
	closeErr error
}

// New 创建并验活连接池；失败时关闭已创建的连接池。
// 客户端由调用方通过 Close 显式关闭，查询时再传入操作 context。
func New(cfg Config) (*Client, error) {
	if strings.TrimSpace(cfg.Name) == "" {
		return nil, errors.New("sqlitex: empty database name")
	}
	if cfg.SlowThreshold < 0 {
		return nil, errors.New("sqlitex: negative slow threshold")
	}
	if cfg.SlowThreshold == 0 {
		cfg.SlowThreshold = 200 * time.Millisecond
	}
	poolCfg, err := normalizePool(cfg.Pool)
	if err != nil {
		return nil, fmt.Errorf("sqlitex: %w", err)
	}
	// SQLite 在解码 file: URI 前忽略 fragment；分类、参数合并和驱动必须使用同一有效 DSN。
	if strings.HasPrefix(cfg.DSN, "file:") {
		cfg.DSN, _, _ = strings.Cut(cfg.DSN, "#")
	}
	// 驱动把 DSN 传给 C 字符串；截断会改变实际文件名或参数。
	if strings.IndexByte(cfg.DSN, 0) >= 0 {
		return nil, errors.New("sqlitex: NUL in DSN")
	}
	name, rawQuery, _ := strings.Cut(cfg.DSN, "?")
	// 驱动只在问号前有文件名时解析参数，否则可能将整段参数当作文件名。
	if strings.TrimSpace(name) == "" {
		return nil, errors.New("sqlitex: empty DSN")
	}
	query, err := url.ParseQuery(rawQuery)
	if err != nil {
		return nil, fmt.Errorf("sqlitex: invalid DSN parameters: %w", err)
	}
	isMemory, isPrivate, err := classifyMemoryDSN(name, query)
	if err != nil {
		return nil, err
	}
	if isMemory && (poolCfg.ConnMaxLifetime > 0 || poolCfg.ConnMaxIdleTime > 0) {
		return nil, errors.New("sqlitex: in-memory database cannot recycle connections")
	}
	if poolCfg.MaxOpenConns > 1 && isPrivate {
		return nil, errors.New("sqlitex: private in-memory database requires one open connection")
	}
	dsn, err := configureDSN(cfg, name, query, isMemory)
	if err != nil {
		return nil, err
	}

	pool, err := sql.Open("sqlite3", dsn)
	if err != nil {
		return nil, fmt.Errorf("sqlitex: open database: %w", err)
	}
	if err := gormcore.ConfigureAndPing(context.Background(), pool, poolCfg); err != nil {
		return nil, fmt.Errorf("sqlitex: ping database %q: %w", cfg.Name, err)
	}

	// 方言的版本探测使用 Background；连接池仍由 New 持有并负责失败清理。
	db, err := gormcore.Open(pool, gormsqlite.New(gormsqlite.Config{
		Conn: pool,
	}), newTraceLogger(cfg))
	if err != nil {
		return nil, fmt.Errorf("sqlitex: initialize database %q: %w", cfg.Name, err)
	}
	return &Client{db: db, pool: pool}, nil
}

// 驱动优先使用短参数（包括空值），同名参数取首值。
func driverParam(query url.Values, short, long string) string {
	if query.Has(short) {
		return query.Get(short)
	}
	return query.Get(long)
}

func configureDSN(cfg Config, name string, query url.Values, isMemory bool) (string, error) {
	if cfg.JournalMode != "" {
		query.Del("_journal")
		query.Set("_journal_mode", string(cfg.JournalMode))
	}
	// 内存库会将 WAL 静默降级。
	if isMemory && strings.EqualFold(driverParam(query, "_journal", "_journal_mode"), string(JournalModeWAL)) {
		return "", errors.New("sqlitex: WAL requires a file database")
	}
	// 转换为驱动使用的整数毫秒前，拒绝负值、精度丢失和溢出。
	if cfg.BusyTimeout < 0 || cfg.BusyTimeout%time.Millisecond != 0 || cfg.BusyTimeout/time.Millisecond > 1<<31-1 {
		return "", errors.New("sqlitex: invalid busy timeout")
	}
	if cfg.BusyTimeout > 0 {
		query.Del("_timeout")
		query.Set("_busy_timeout", strconv.FormatInt(cfg.BusyTimeout.Milliseconds(), 10))
	} else if value := driverParam(query, "_timeout", "_busy_timeout"); value != "" {
		// 驱动按 64 位解析，超过 SQLite 的有符号 32 位范围可能意外关闭锁等待。
		ms, err := strconv.ParseInt(value, 10, 32)
		if err != nil || ms < 0 {
			return "", errors.New("sqlitex: invalid busy timeout")
		}
	}
	if cfg.JournalMode == "" && cfg.Synchronous == "" && cfg.BusyTimeout == 0 && cfg.ForeignKeys == nil {
		return cfg.DSN, nil
	}

	// 驱动同时支持长短参数名；显式字段覆盖 DSN 中的两种写法。
	if cfg.Synchronous != "" {
		query.Del("_sync")
		query.Set("_synchronous", string(cfg.Synchronous))
	}
	if cfg.ForeignKeys != nil {
		query.Del("_fk")
		query.Set("_foreign_keys", strconv.FormatBool(*cfg.ForeignKeys))
	}
	return name + "?" + query.Encode(), nil
}

func normalizePool(pool Pool) (Pool, error) {
	return gormcore.NormalizePool(pool, Pool{
		MaxOpenConns: 1,
		MaxIdleConns: 1,
	})
}

// 私有内存库的每条物理连接各自持有一份数据；所有内存库都会在最后一条连接关闭后消失。
func classifyMemoryDSN(name string, query url.Values) (memory, private bool, err error) {
	for key, values := range query {
		// 只保护影响内存库分类的参数；SQLite 会截断参数名中的 NUL 后缀。
		parameter, _, _ := strings.Cut(key, "\x00")
		if parameter != "mode" && parameter != "cache" && parameter != "vfs" {
			continue
		}
		if parameter != key {
			return false, false, errors.New("sqlitex: NUL in DSN parameters")
		}
		for _, value := range values {
			if strings.IndexByte(value, 0) >= 0 {
				return false, false, errors.New("sqlitex: NUL in DSN parameters")
			}
		}
	}
	// Go 和 SQLite 对重复 URI 参数的取值顺序不同，必须在内存库校验前拒绝。
	for _, key := range []string{"mode", "cache", "vfs"} {
		if len(query[key]) > 1 {
			return false, false, fmt.Errorf("sqlitex: duplicate DSN parameter %q", key)
		}
	}
	if name == ":memory:" {
		return true, true, nil
	}
	rawPath, fileURI := strings.CutPrefix(name, "file:")
	if !fileURI {
		// 驱动对普通文件名也解析 vfs，但不对文件名进行 URI 解码。
		if name != "" && query.Get("vfs") == "memdb" {
			return true, len(name) <= 1 || (name[0] != '/' && name[0] != '\\'), nil
		}
		return false, false, nil
	}
	// SQLite 按解码后的 URI 路径识别内存库；仅用于分类，不改写传给驱动的 DSN。
	// 空文件名会让每条物理连接打开自己的临时库。单独的 authority 也没有文件名。
	if authority, ok := strings.CutPrefix(rawPath, "//"); rawPath == "" || (ok && !strings.Contains(authority, "/")) {
		return false, false, errors.New("sqlitex: empty DSN file path")
	} else if ok {
		// authority 不属于文件名，例如 file://localhost/ 的实际路径只有一个分隔符。
		rawPath = authority[strings.IndexByte(authority, '/'):]
	}
	path, err := url.PathUnescape(rawPath)
	if err != nil {
		return false, false, fmt.Errorf("sqlitex: invalid DSN path: %w", err)
	}
	if strings.IndexByte(path, 0) >= 0 {
		return false, false, errors.New("sqlitex: NUL in DSN file path")
	}
	// 原生内存模式不经过 memdb VFS，共享性由 cache 决定。
	if path == ":memory:" || query.Get("mode") == "memory" {
		return true, query.Get("cache") != "shared", nil
	}
	if query.Get("vfs") == "memdb" {
		// memdb 共享名称须以分隔符开头且长度大于 1；单个分隔符仍是私有库。
		return true, len(path) <= 1 || (path[0] != '/' && path[0] != '\\'), nil
	}
	return false, false, nil
}

// DB 返回绑定当前请求 ctx 的 GORM 会话。传入 nil 会 panic。
// 每次独立操作重新获取会话，不跨请求复用查询链。
func (c *Client) DB(ctx context.Context) *gorm.DB {
	if ctx == nil {
		panic("sqlitex: nil context")
	}
	return c.db.WithContext(ctx)
}

// Close 关闭连接池；重复调用返回首次关闭结果。
func (c *Client) Close() error {
	c.close.Do(func() {
		c.closeErr = c.pool.Close()
	})
	return c.closeErr
}
