package sqlitex

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/mattn/go-sqlite3"
)

func TestNewRejectsInvalidDSNBusyTimeout(t *testing.T) {
	for _, query := range []string{
		"_timeout=-1",
		"_busy_timeout=2147483648",
		"_timeout=4294967297&_busy_timeout=100",
		"_busy_timeout=-1&_busy_timeout=100",
		"_timeout=1.5",
	} {
		client, err := New(Config{
			Name: "invalid-timeout",
			DSN:  ":memory:?" + query,
		})
		if client != nil {
			_ = client.Close()
		}
		if client != nil || err == nil || err.Error() != "sqlitex: invalid busy timeout" {
			t.Errorf("应在打开前拒绝 %q: %v", query, err)
		}
	}
}

func TestEffectiveDSNBusyTimeout(t *testing.T) {
	for _, tc := range []struct {
		query    string
		override time.Duration
		want     int
	}{
		{query: "_timeout=0", want: 0},
		{query: "_busy_timeout=2147483647", want: 2147483647},
		{query: "_busy_timeout=-1&_timeout=800", want: 800},
		{query: "_timeout=&_busy_timeout=-1", want: 5000},
		{query: "_timeout=900&_timeout=-1", want: 900},
		{
			query:    "_timeout=-1&_busy_timeout=2147483648",
			override: 1700 * time.Millisecond,
			want:     1700,
		},
	} {
		t.Run(tc.query, func(t *testing.T) {
			client, err := New(Config{
				Name:        "timeout",
				DSN:         ":memory:?" + tc.query,
				BusyTimeout: tc.override,
			})
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close()
			var got int
			if err := client.DB(t.Context()).Raw("PRAGMA busy_timeout").Scan(&got).Error; err != nil {
				t.Fatal(err)
			}
			if got != tc.want {
				t.Fatalf("锁等待时间为 %d 毫秒，期望 %d", got, tc.want)
			}
		})
	}
}

func TestWALBusyTimeoutCanOutlastRequest(t *testing.T) {
	client, err := New(Config{
		Name:        "wal-lock",
		DSN:         testDSN(t),
		JournalMode: JournalModeWAL,
		BusyTimeout: 300 * time.Millisecond,
		Pool: Pool{
			MaxOpenConns: 2,
			MaxIdleConns: 2,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	db := client.DB(ctx)
	if err := db.Exec("CREATE TABLE records (id INTEGER PRIMARY KEY)").Error; err != nil {
		t.Fatal(err)
	}
	tx := db.Begin()
	if tx.Error != nil {
		t.Fatal(tx.Error)
	}
	defer tx.Rollback()
	if err := tx.Exec("INSERT INTO records VALUES (1)").Error; err != nil {
		t.Fatal(err)
	}

	// 第一条连接持有写锁，第二条连接仍能读取已提交的快照。
	var count int64
	if err := db.Table("records").Count(&count).Error; err != nil || count != 0 {
		t.Fatalf("并发读取应看不到未提交的数据: count=%d err=%v", count, err)
	}

	// 当前驱动在 SQLite 等锁期间无法立即中断。只检查返回时的状态，避免依赖精确耗时。
	request, stop := context.WithTimeout(ctx, 75*time.Millisecond)
	defer stop()
	err = client.DB(request).Exec("INSERT INTO records VALUES (2)").Error
	sqliteErr, ok := errors.AsType[sqlite3.Error](err)
	if !ok || sqliteErr.Code != sqlite3.ErrBusy || request.Err() != context.DeadlineExceeded {
		t.Fatalf("第二次写入应在请求超时后返回 SQLITE_BUSY: err=%v context=%v", err, request.Err())
	}
}
