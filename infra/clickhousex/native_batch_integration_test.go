package clickhousex

import (
	"context"
	"crypto/rand"
	"errors"
	"net"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"gorm.io/gorm"
)

// GORM 按模型类型缓存表名，每个测试进程分配独立的表。
var nativeBatchTable = "pixiu_native_batch_" + rand.Text()

type nativeBatchEvent struct {
	ID        uint64
	SampledAt time.Time `gorm:"type:DateTime64(9)"`
	Labels    []string  `gorm:"type:Array(String)"`
	State     string    `gorm:"default:ready"`
	Hook      string
}

func (nativeBatchEvent) TableName() string { return nativeBatchTable }

func (e *nativeBatchEvent) BeforeCreate(*gorm.DB) error {
	e.Hook = "row-" + strconv.FormatUint(e.ID, 10)
	return nil
}

func TestNativeCreateInBatches(t *testing.T) {
	dsn := os.Getenv("PIXIU_CLICKHOUSE_TEST_DSN")
	if dsn == "" {
		t.Skip("未设置 PIXIU_CLICKHOUSE_TEST_DSN，跳过 ClickHouse Native 集成测试")
	}
	opts, err := clickhouse.ParseDSN(dsn)
	if err != nil || opts.Protocol != clickhouse.Native || len(opts.Addr) != 1 {
		t.Fatal("PIXIU_CLICKHOUSE_TEST_DSN 须为单端点 Native DSN")
	}
	host, portText, err := net.SplitHostPort(opts.Addr[0])
	if err != nil {
		t.Fatal("测试地址须包含主机和端口")
	}
	port, err := strconv.Atoi(portText)
	if err != nil {
		t.Fatal("测试端口须为数字")
	}
	client, err := New(Config{
		Name: "native-batch-test",
		Nodes: []Node{{
			Host: host,
			Port: port,
		}},
		Database: opts.Auth.Database,
		Username: opts.Auth.Username,
		Password: opts.Auth.Password,
		TLS:      opts.TLS,
		Pool:     Pool{MaxOpenConns: 1},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := client.Close(); err != nil {
			t.Error(err)
		}
	})
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	db := client.DB(ctx)
	if err := db.Exec("CREATE TABLE " + nativeBatchTable + ` (
		id UInt64,
		sampled_at DateTime64(9, 'UTC'),
		labels Array(String),
		state String,
		hook String,
		CONSTRAINT valid_id CHECK id != 999
	) ENGINE = Memory`).Error; err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := client.DB(cleanupCtx).Exec("DROP TABLE " + nativeBatchTable).Error; err != nil {
			t.Error(err)
		}
	})

	stamp := time.Date(2026, 1, 2, 3, 4, 5, 123456789, time.UTC)
	event := func(id uint64) nativeBatchEvent {
		return nativeBatchEvent{
			ID:        id,
			SampledAt: stamp,
			Labels:    []string{"alpha", "beta"},
		}
	}
	// 同一事务拆批应在第二次 Prepare 时被拒绝，随后独立分批仍能正常写入。
	rejected := []nativeBatchEvent{event(11), event(12)}
	if err := db.CreateInBatches(&rejected, 1).Error; !errors.Is(err, errMultipleBatches) {
		t.Fatalf("同一事务内拆批返回错误: %v", err)
	}
	rows := []nativeBatchEvent{event(1), event(2), event(3), event(4), event(5)}
	if confirmed, err := client.CreateInBatches(ctx, rows, 2); err != nil || confirmed != len(rows) {
		t.Fatalf("完整写入返回 confirmed=%d err=%v", confirmed, err)
	}
	failedRows := []nativeBatchEvent{event(6), event(7), event(999), event(9), event(10)}
	if confirmed, err := client.CreateInBatches(ctx, failedRows, 2); err == nil || confirmed != 2 {
		t.Fatalf("第二批违反表约束，返回 confirmed=%d err=%v", confirmed, err)
	}
	result, err := db.Raw("SELECT id, toUnixTimestamp64Nano(sampled_at), arrayStringConcat(labels, ','), state, hook FROM " + nativeBatchTable + " ORDER BY id").Rows()
	if err != nil {
		t.Fatal(err)
	}
	defer result.Close()
	var count uint64
	for result.Next() {
		var id uint64
		var nanos int64
		var labels, state, hook string
		if err := result.Scan(&id, &nanos, &labels, &state, &hook); err != nil {
			t.Fatal(err)
		}
		count++
		if id != count || nanos != stamp.UnixNano() || labels != "alpha,beta" || state != "ready" || hook != "row-"+strconv.FormatUint(id, 10) {
			t.Fatalf("第 %d 行数据不符：id=%d nanos=%d labels=%q state=%q hook=%q", count, id, nanos, labels, state, hook)
		}
	}
	if err := result.Err(); err != nil {
		t.Fatal(err)
	}
	if count != 7 {
		t.Fatalf("服务端实收 %d 行，期望成功调用的 5 行及失败前已提交的 2 行", count)
	}
}
