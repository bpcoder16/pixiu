package clickhousex

import (
	"context"
	"crypto/tls"
	"database/sql/driver"
	"errors"
	"net"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
)

var errMultipleBatches = errors.New("clickhousex: only one prepared batch is allowed per transaction")

// 保留官方驱动的可选接口，尤其是数组等参数依赖的 NamedValueChecker。
type clickHouseConn interface {
	driver.Conn
	driver.ConnBeginTx
	driver.ConnPrepareContext
	driver.ExecerContext
	driver.QueryerContext
	driver.Pinger
	driver.SessionResetter
	driver.NamedValueChecker
}

type batchConnector struct {
	driver.Connector
}

func (c batchConnector) Connect(ctx context.Context) (driver.Conn, error) {
	conn, err := c.Connector.Connect(ctx)
	if err != nil {
		return nil, err
	}
	ch, ok := conn.(clickHouseConn)
	if !ok {
		_ = conn.Close()
		return nil, errors.New("clickhousex: incompatible ClickHouse driver connection")
	}
	return &batchConn{clickHouseConn: ch}, nil
}

// database/sql 串行使用单条连接，事务状态随连接复用，无需逐批分配或加锁。
type batchConn struct {
	clickHouseConn
	tx       driver.Tx
	prepared bool
	rejected bool
	discard  bool
}

// database/sql 对每行的每个参数都调用此方法，显式转发可降低嵌入接口的调用开销。
func (c *batchConn) CheckNamedValue(nv *driver.NamedValue) error {
	return c.clickHouseConn.CheckNamedValue(nv)
}

func (c *batchConn) Begin() (driver.Tx, error) {
	return c.BeginTx(context.Background(), driver.TxOptions{})
}

func (c *batchConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	tx, err := c.clickHouseConn.BeginTx(ctx, opts)
	if err != nil {
		return nil, err
	}
	c.tx = tx
	return c, nil
}

func (c *batchConn) Prepare(query string) (driver.Stmt, error) {
	return c.PrepareContext(context.Background(), query)
}

func (c *batchConn) PrepareContext(ctx context.Context, query string) (driver.Stmt, error) {
	// 驱动的 Commit 只发送最后一次 Prepare 的批次，必须在覆盖前拒绝。
	if c.prepared {
		c.rejected = true
		return nil, errMultipleBatches
	}
	stmt, err := c.clickHouseConn.PrepareContext(ctx, query)
	c.prepared = err == nil && c.tx != nil
	return stmt, err
}

func (c *batchConn) Commit() error {
	if c.rejected {
		// 即使 Hook 忽略第二次 Prepare 的错误，也不能提交第一批。
		_ = c.Rollback()
		return errMultipleBatches
	}
	return c.detachTx().Commit()
}

func (c *batchConn) Rollback() error {
	// ClickHouse 驱动回滚时关闭底层连接，不能再交给等待连接的请求。
	c.discard = true
	return c.detachTx().Rollback()
}

// IsValid 供 database/sql 在归还连接时检查。
func (c *batchConn) IsValid() bool {
	return !c.discard
}

func (c *batchConn) detachTx() driver.Tx {
	tx := c.tx
	c.tx = nil
	c.prepared = false
	c.rejected = false
	return tx
}

// 原生驱动的拨号和握手未完整遵循 context；只在 Connect 期间绑定取消，避免影响已建立的连接。
type nativeConnector struct {
	driver.Connector
	options clickhouse.Options
}

func (c nativeConnector) Connect(ctx context.Context) (driver.Conn, error) {
	options := c.options
	var rawConn net.Conn
	var stop func() bool
	options.DialContext = func(dialCtx context.Context, addr string) (net.Conn, error) {
		// 同一次 Connect 可能依次尝试多个地址，先释放上次握手失败的连接。
		if stop != nil {
			stop()
			stop = nil
			_ = rawConn.Close()
		}
		timeout := options.DialTimeout
		if timeout == 0 {
			timeout = 30 * time.Second // 与 ClickHouse 驱动的默认建连超时一致。
		}
		dialer := &net.Dialer{Timeout: timeout}
		var err error
		if options.TLS != nil {
			rawConn, err = (&tls.Dialer{NetDialer: dialer, Config: options.TLS}).DialContext(dialCtx, "tcp", addr)
		} else {
			rawConn, err = dialer.DialContext(dialCtx, "tcp", addr)
		}
		if err == nil {
			conn := rawConn
			// 驱动握手会重设 socket deadline；取消时直接关闭连接才能保证初始化预算。
			stop = context.AfterFunc(dialCtx, func() { _ = conn.Close() })
		}
		return rawConn, err
	}
	conn, err := clickhouse.Connector(&options).Connect(ctx)
	if stop != nil {
		stop()
		stop = nil
	}
	if ctx.Err() != nil {
		err = ctx.Err()
	}
	if err != nil {
		if conn != nil {
			_ = conn.Close()
		} else if rawConn != nil {
			_ = rawConn.Close()
		}
		return nil, err
	}
	return conn, nil
}
