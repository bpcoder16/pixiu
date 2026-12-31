package clickhousex

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	chproto "github.com/ClickHouse/ch-go/proto"
	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/column"
	"github.com/ClickHouse/clickhouse-go/v2/lib/proto"
	"gorm.io/gorm"
)

func TestDryRunRejectsCreateBeforeTransaction(t *testing.T) {
	type event struct {
		ID uint64
	}
	client := newHTTPWriteClient(t, func(_ http.ResponseWriter, ids []uint64) {
		t.Errorf("DryRun 意外发送 INSERT: %v", ids)
	})
	db := client.DB(t.Context()).Session(&gorm.Session{DryRun: true})
	rows := []event{{ID: 1}, {ID: 2}}
	for _, value := range []any{&rows[0], &rows} {
		if err := db.Create(value).Error; !errors.Is(err, gorm.ErrDryRunModeUnsupported) {
			t.Errorf("DryRun Create(%T) 返回错误: %v", value, err)
		}
	}
	if err := db.CreateInBatches(&rows, 1).Error; !errors.Is(err, gorm.ErrDryRunModeUnsupported) {
		t.Errorf("DryRun 拆批写入返回错误: %v", err)
	}
	query := db.Find(&[]event{})
	if query.Error != nil || !strings.HasPrefix(query.Statement.SQL.String(), "SELECT") {
		t.Errorf("DryRun 查询失败: SQL=%q, err=%v", query.Statement.SQL.String(), query.Error)
	}

	// 关闭连接池后仍应得到同一错误，确保普通 Create 在默认事务借用连接前被拒绝。
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
	if err := db.Create(&rows[0]).Error; !errors.Is(err, gorm.ErrDryRunModeUnsupported) {
		t.Errorf("连接池关闭后 DryRun Create 返回错误: %v", err)
	}
}

func TestCreateSendsBatchAndReturnsCommitError(t *testing.T) {
	type event struct {
		ID uint64
	}
	for _, tc := range []struct {
		name   string
		ids    []uint64
		reject bool
	}{
		{
			name: "single",
			ids:  []uint64{1},
		},
		{
			name: "batch",
			ids:  []uint64{2, 3},
		},
		{
			name:   "commit error",
			ids:    []uint64{4},
			reject: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// 使用真实驱动与方言，模拟服务端确认收到的 Native 数据块。
			writes := make(chan []uint64, 4)
			client := newHTTPWriteClient(t, func(w http.ResponseWriter, ids []uint64) {
				writes <- ids
				if tc.reject {
					http.Error(w, "insert rejected", http.StatusInternalServerError)
				}
			})
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			var err error
			var events []event
			for _, id := range tc.ids {
				events = append(events, event{ID: id})
			}
			if len(events) == 1 {
				err = client.DB(ctx).Create(&events[0]).Error
			} else {
				err = client.DB(ctx).Create(&events).Error
			}
			if tc.reject {
				if err == nil || !strings.Contains(err.Error(), "insert rejected") {
					t.Fatalf("提交失败未返回: %v", err)
				}
			} else if err != nil {
				t.Fatal(err)
			}
			select {
			case got := <-writes:
				if !slices.Equal(got, tc.ids) {
					t.Fatalf("写入数据=%v, want %v", got, tc.ids)
				}
			default:
				t.Fatal("Create 返回后服务端仍未收到 INSERT")
			}
			if len(writes) != 0 {
				t.Fatal("出现额外写入或隐式重试")
			}
		})
	}
}

func TestSinglePreparedBatchCanRollbackAndCommit(t *testing.T) {
	type event struct {
		ID uint64
	}
	writes := make(chan []uint64, 2)
	client := newHTTPWriteClient(t, func(_ http.ResponseWriter, ids []uint64) {
		writes <- ids
	})
	db := client.DB(t.Context())
	tx := db.Begin()
	if err := tx.Create(&event{ID: 1}).Error; err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback().Error; err != nil {
		t.Fatal(err)
	}
	if idle := client.pool.Stats().Idle; idle != 0 {
		t.Fatalf("回滚已关闭底层连接，池中仍有 %d 条空闲连接", idle)
	}
	rows := []event{{ID: 2}, {ID: 3}}
	if err := db.Create(&rows).Error; err != nil {
		t.Fatal(err)
	}
	if len(writes) != 1 || !slices.Equal(<-writes, []uint64{2, 3}) {
		t.Fatal("服务端应只收到随后成功提交的单批数据")
	}
	if idle := client.pool.Stats().Idle; idle != 1 {
		t.Fatalf("成功提交的连接应保留复用，空闲连接数=%d", idle)
	}
}

func TestRejectMultiplePreparedBatches(t *testing.T) {
	type event struct {
		ID uint64
	}
	client := newHTTPWriteClient(t, func(_ http.ResponseWriter, ids []uint64) {
		t.Errorf("同一事务准备多批时不应提交 INSERT: %v", ids)
	})
	db := client.DB(t.Context())
	rows := []event{{ID: 1}, {ID: 2}}
	tx := db.Begin()
	if err := tx.Create(&rows[0]).Error; err != nil {
		t.Fatal(err)
	}
	if err := tx.Create(&rows[1]).Error; !errors.Is(err, errMultipleBatches) {
		t.Errorf("同一事务内第二次 Create 返回错误: %v", err)
	}
	if err := tx.Commit().Error; !errors.Is(err, errMultipleBatches) {
		t.Errorf("重复准备批次后 Commit 返回错误: %v", err)
	}
	if err := db.CreateInBatches(&rows, 1).Error; !errors.Is(err, errMultipleBatches) {
		t.Errorf("GORM CreateInBatches 拆批返回错误: %v", err)
	}
	if err := db.Session(&gorm.Session{CreateBatchSize: 1}).Create(&rows).Error; !errors.Is(err, errMultipleBatches) {
		t.Errorf("CreateBatchSize 拆批返回错误: %v", err)
	}

	type parent struct {
		ID    uint64
		Child event `gorm:"foreignKey:ID"`
	}
	parents := []parent{{ID: 1, Child: event{ID: 1}}}
	if n, err := client.CreateInBatches(t.Context(), parents, 1); n != 0 || !errors.Is(err, errMultipleBatches) {
		t.Errorf("自动保存关联时 confirmed=%d err=%v", n, err)
	}
}

type hookBatchEvent struct {
	ID       uint64
	BeforeID uint64 `gorm:"-"`
	AfterID  uint64 `gorm:"-"`
}

func (e *hookBatchEvent) BeforeCreate(tx *gorm.DB) error {
	if e.BeforeID != 0 {
		return tx.Create(&hookBatchEvent{ID: e.BeforeID}).Error
	}
	return nil
}

func (e *hookBatchEvent) AfterCreate(tx *gorm.DB) error {
	if e.AfterID != 0 {
		// 模拟 Hook 忽略内部写入错误，外层 Commit 仍须拒绝当前批。
		_ = tx.Create(&hookBatchEvent{ID: e.AfterID}).Error
	}
	return nil
}

func TestCreateInBatchesRejectsHookWrites(t *testing.T) {
	for _, row := range []hookBatchEvent{{ID: 2, BeforeID: 20}, {ID: 2, AfterID: 20}} {
		writes := make(chan []uint64, 4)
		client := newHTTPWriteClient(t, func(_ http.ResponseWriter, ids []uint64) {
			writes <- ids
		})
		rows := []hookBatchEvent{{ID: 1}, row, {ID: 3}}
		confirmed, err := client.CreateInBatches(t.Context(), rows, 1)
		if confirmed != 1 || !errors.Is(err, errMultipleBatches) {
			t.Errorf("Hook 额外写入 %+v: confirmed=%d err=%v", row, confirmed, err)
		}
		if len(writes) != 1 || !slices.Equal(<-writes, []uint64{1}) {
			t.Errorf("Hook 额外写入 %+v: 只应提交第一批", row)
		}
	}
}

func TestCreateInBatchesTracksConfirmedRows(t *testing.T) {
	type event struct {
		ID uint64
	}
	for _, name := range []string{"success", "second commit rejected", "second response lost"} {
		t.Run(name, func(t *testing.T) {
			writes := make(chan []uint64, 5)
			client := newHTTPWriteClient(t, func(w http.ResponseWriter, ids []uint64) {
				writes <- ids
				if len(writes) != 2 {
					return
				}
				switch name {
				case "second commit rejected":
					http.Error(w, "insert rejected", http.StatusInternalServerError)
				case "second response lost":
					// 服务端已完整接收本批，关闭连接而不向客户端返回提交结果。
					conn, _, err := http.NewResponseController(w).Hijack()
					if err != nil {
						t.Error(err)
						return
					}
					_ = conn.Close()
				}
			})
			rows := []event{{ID: 1}, {ID: 2}, {ID: 3}, {ID: 4}, {ID: 5}}
			confirmed, err := client.CreateInBatches(context.Background(), rows, 2)
			wantBatches := [][]uint64{{1, 2}, {3, 4}, {5}}
			wantConfirmed := len(rows)
			if name != "success" {
				wantBatches = wantBatches[:2]
				wantConfirmed = 2
				if err == nil || (name == "second commit rejected" && !strings.Contains(err.Error(), "insert rejected")) {
					t.Fatalf("提交错误=%v", err)
				}
			} else if err != nil {
				t.Fatal(err)
			}
			if confirmed != wantConfirmed || len(writes) != len(wantBatches) {
				t.Fatalf("已确认=%d 请求数=%d，预期 %d/%d", confirmed, len(writes), wantConfirmed, len(wantBatches))
			}
			for _, want := range wantBatches {
				if got := <-writes; !slices.Equal(got, want) {
					t.Fatalf("服务端收到 %v，预期 %v", got, want)
				}
			}
		})
	}
}

func TestCreateInBatchesBoundaries(t *testing.T) {
	type event struct {
		ID uint64
	}
	client := newHTTPWriteClient(t, func(http.ResponseWriter, []uint64) {
		t.Error("意外的 INSERT")
	})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	rows := []event{{ID: 1}}
	if n, err := client.CreateInBatches(ctx, rows, 1); n != 0 || !errors.Is(err, context.Canceled) {
		t.Fatalf("已取消请求: %d, %v", n, err)
	}
	if n, err := client.CreateInBatches(context.Background(), rows, 0); n != 0 || err == nil {
		t.Fatalf("非法批大小: %d, %v", n, err)
	}
	if n, err := client.CreateInBatches(context.Background(), []event(nil), 2); n != 0 || err != nil {
		t.Fatalf("空切片: %d, %v", n, err)
	}
}

type cancelBatchEvent struct {
	ID     uint64
	Cancel context.CancelFunc `gorm:"-"`
}

func (event *cancelBatchEvent) BeforeCreate(*gorm.DB) error {
	if event.Cancel != nil {
		event.Cancel()
	}
	return nil
}

func TestCreateInBatchesStopsOnCancellation(t *testing.T) {
	writes := make(chan []uint64, 3)
	client := newHTTPWriteClient(t, func(_ http.ResponseWriter, ids []uint64) {
		writes <- ids
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	rows := []cancelBatchEvent{
		{ID: 1},
		{ID: 2, Cancel: cancel},
		{ID: 3},
	}
	confirmed, err := client.CreateInBatches(ctx, rows, 1)
	if !errors.Is(err, context.Canceled) || confirmed != 1 {
		t.Fatalf("后续批次取消: confirmed=%d err=%v", confirmed, err)
	}
	if len(writes) != 1 || !slices.Equal(<-writes, []uint64{1}) {
		t.Fatal("取消后仍有批次发出")
	}
}

func newHTTPWriteClient(t *testing.T, onWrite func(http.ResponseWriter, []uint64)) *Client {
	t.Helper()
	hello := encodeHTTPHello(t)
	ping := encodeHTTPBlock(t, []string{"1"}, []string{"UInt8"}, uint8(1))
	describe := encodeHTTPBlock(t,
		[]string{"name", "type", "default_type", "default_expression", "comment", "codec_expression", "ttl_expression"},
		[]string{"String", "String", "String", "String", "String", "String", "String"},
		"id", "UInt64", "", "", "", "", "",
	)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
			return
		}
		query := r.URL.Query().Get("query")
		if query == "" {
			query = string(body)
		}
		switch {
		case strings.HasPrefix(query, "SELECT displayName()"):
			_, _ = w.Write(hello)
		case query == "SELECT 1":
			_, _ = w.Write(ping)
		case strings.HasPrefix(query, "DESCRIBE TABLE"):
			_, _ = w.Write(describe)
		case strings.HasPrefix(query, "INSERT"):
			block := proto.NewBlock()
			if err := block.Decode(chproto.NewReader(bytes.NewReader(body)), 0); err != nil {
				t.Error(err)
				http.Error(w, "invalid block", http.StatusBadRequest)
				return
			}
			var ids []uint64
			for i := 0; i < block.Rows(); i++ {
				var id uint64
				if err := block.Columns[0].ScanRow(&id, i); err != nil {
					t.Error(err)
					return
				}
				ids = append(ids, id)
			}
			onWrite(w, ids)
		default:
			t.Errorf("非预期查询: %s", query)
			http.Error(w, "unexpected query", http.StatusBadRequest)
		}
	}))
	t.Cleanup(server.Close)
	host, portText, err := net.SplitHostPort(strings.TrimPrefix(server.URL, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	port, err := strconv.Atoi(portText)
	if err != nil {
		t.Fatal(err)
	}
	client, err := New(Config{
		Name: "write-test",
		Nodes: []Node{{
			Host: host,
			Port: port,
		}},
		Database: "default",
		Username: "default",
		Protocol: clickhouse.HTTP,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	return client
}

func encodeHTTPBlock(t *testing.T, names, types []string, values ...any) []byte {
	t.Helper()
	block := proto.NewBlock()
	for i, name := range names {
		if err := block.AddColumn(name, column.Type(types[i])); err != nil {
			t.Fatal(err)
		}
	}
	if err := block.Append(values...); err != nil {
		t.Fatal(err)
	}
	buf := &chproto.Buffer{}
	if err := block.Encode(buf, clickhouse.ClientTCPProtocolVersion); err != nil {
		t.Fatal(err)
	}
	return buf.Buf
}
