package clickhousex

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	chproto "github.com/ClickHouse/ch-go/proto"
	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/proto"
)

func TestNewHTTPInitializationTimeout(t *testing.T) {
	for _, stage := range []string{"hello", "ping"} {
		t.Run(stage, func(t *testing.T) {
			hello := encodeHTTPBlock(t,
				[]string{"displayName()", "version()", "revision()", "timezone()"},
				[]string{"String", "String", "UInt32", "String"},
				"test", "25.1.1", uint32(clickhouse.ClientTCPProtocolVersion), "UTC",
			)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, _ := io.ReadAll(r.Body)
				query := r.URL.Query().Get("query")
				if query == "" {
					query = string(body)
				}
				if stage == "ping" && strings.HasPrefix(query, "SELECT displayName()") {
					_, _ = w.Write(hello)
					return
				}
				// 已发送响应头，但不返回响应体；驱动的 ResponseHeaderTimeout 无法覆盖。
				w.WriteHeader(http.StatusOK)
				w.(http.Flusher).Flush()
				select {
				case <-r.Context().Done():
				case <-time.After(2 * time.Second):
				}
			}))
			defer server.Close()
			start := time.Now()
			client, err := New(Config{
				Name:        "timeout",
				InitTimeout: 100 * time.Millisecond,
				Nodes:       []Node{listenerNode(server.Listener)},
				Database:    "default",
				Username:    "default",
				Protocol:    clickhouse.HTTP,
			})
			if client != nil {
				_ = client.Close()
			}
			if client != nil || !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("HTTP 初始化 %s 未返回超时: client=%v err=%v", stage, client, err)
			}
			if elapsed := time.Since(start); elapsed > time.Second {
				t.Fatalf("初始化超时未及时返回: %v", elapsed)
			}
		})
	}
}

func listenerNode(listener net.Listener) Node {
	addr := listener.Addr().(*net.TCPAddr)
	return Node{
		Host: addr.IP.String(),
		Port: addr.Port,
	}
}

func TestHTTPNodeFailoverAndRecovery(t *testing.T) {
	hello := encodeHTTPBlock(t,
		[]string{"displayName()", "version()", "revision()", "timezone()"},
		[]string{"String", "String", "UInt32", "String"},
		"test", "25.1.1", uint32(clickhouse.ClientTCPProtocolVersion), "UTC",
	)
	ping := encodeHTTPBlock(t, []string{"1"}, []string{"UInt8"}, uint8(1))
	var firstDown, secondDown atomic.Bool
	newNode := func(down *atomic.Bool) Node {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if down.Load() {
				http.Error(w, "unavailable", http.StatusServiceUnavailable)
				return
			}
			body, _ := io.ReadAll(r.Body)
			query := r.URL.Query().Get("query")
			if query == "" {
				query = string(body)
			}
			switch {
			case strings.HasPrefix(query, "SELECT displayName()"):
				_, _ = w.Write(hello)
			case query == "SELECT 1":
				_, _ = w.Write(ping)
			default:
				t.Errorf("非预期查询: %s", query)
				http.Error(w, "unexpected query", http.StatusBadRequest)
			}
		}))
		t.Cleanup(server.Close)
		return listenerNode(server.Listener)
	}
	cfg := Config{
		Name:             "failover",
		Database:         "default",
		Username:         "default",
		Protocol:         clickhouse.HTTP,
		Nodes:            []Node{newNode(&firstDown), newNode(&secondDown)},
		ConnOpenStrategy: ConnOpenInOrder,
	}
	firstDown.Store(true)
	client, err := New(cfg)
	if err != nil {
		t.Fatalf("首节点不可用时应通过第二个节点初始化: %v", err)
	}
	defer client.Close()
	pool, err := client.DB(t.Context()).DB()
	if err != nil {
		t.Fatal(err)
	}
	// 每次 Ping 都创建新连接，确保验证的是驱动建连选址。
	pool.SetMaxIdleConns(0)
	firstDown.Store(false)
	secondDown.Store(true)
	if err := pool.PingContext(t.Context()); err != nil {
		t.Fatalf("首节点恢复后应可重新连接: %v", err)
	}
	firstDown.Store(true)
	secondDown.Store(false)
	if err := pool.PingContext(t.Context()); err != nil {
		t.Fatalf("首节点再次故障时应切换至第二个节点: %v", err)
	}
	secondDown.Store(true)
	if other, err := New(cfg); err == nil || other != nil {
		if other != nil {
			_ = other.Close()
		}
		t.Fatalf("全部节点不可用时应初始化失败: client=%v err=%v", other, err)
	}
}

func TestNewNativeInitializationTimeout(t *testing.T) {
	for _, stage := range []string{"handshake", "tls", "ping"} {
		t.Run(stage, func(t *testing.T) {
			cfg := Config{
				Name:        "timeout",
				InitTimeout: 100 * time.Millisecond,
				Nodes:       []Node{testNativeNode(t, stage)},
				Database:    "default",
				Username:    "default",
			}
			if stage == "tls" {
				cfg.TLS = &tls.Config{ServerName: "localhost"}
			}
			start := time.Now()
			client, err := New(cfg)
			if client != nil {
				_ = client.Close()
			}
			if client != nil || !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("原生协议 %s 未返回超时: client=%v err=%v", stage, client, err)
			}
			if elapsed := time.Since(start); elapsed > time.Second {
				t.Fatalf("原生协议初始化超时未及时返回: %v", elapsed)
			}
		})
	}
}

func TestNativeFailoverReleasesInitializationContext(t *testing.T) {
	client, err := New(Config{
		Name:             "startup",
		Nodes:            []Node{testNativeNode(t, "disconnect"), testNativeNode(t, "")},
		Database:         "default",
		Username:         "default",
		ConnOpenStrategy: ConnOpenInOrder,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	pool, err := client.DB(t.Context()).DB()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if err := pool.PingContext(ctx); err != nil {
		t.Fatalf("初始化 context 取消后关闭了正常连接: %v", err)
	}
}

func testNativeNode(t *testing.T, stage string) Node {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(2 * time.Second))
		if stage == "handshake" || stage == "tls" {
			_, _ = io.Copy(io.Discard, conn)
			return
		}
		reader := chproto.NewReader(conn)
		if packet, err := reader.ReadByte(); err != nil || packet != proto.ClientHello {
			return
		}
		if stage == "disconnect" {
			return
		}
		if _, err := reader.Str(); err != nil {
			return
		}
		for range 3 {
			if _, err := reader.UVarInt(); err != nil {
				return
			}
		}
		for range 3 {
			if _, err := reader.Str(); err != nil {
				return
			}
		}
		// 使用不需要 addendum 的协议版本，仅模拟握手与 Ping。
		hello := &chproto.Buffer{}
		hello.PutByte(proto.ServerHello)
		hello.PutString("ClickHouse")
		hello.PutUVarInt(25)
		hello.PutUVarInt(1)
		hello.PutUVarInt(proto.DBMS_MIN_REVISION_WITH_VERSION_PATCH)
		hello.PutString("UTC")
		hello.PutString("test")
		hello.PutUVarInt(1)
		if _, err := conn.Write(hello.Buf); err != nil {
			return
		}
		for {
			packet, err := reader.ReadByte()
			if err != nil || packet != proto.ClientPing {
				return
			}
			if stage == "ping" {
				_, _ = io.Copy(io.Discard, conn)
				return
			}
			if _, err := conn.Write([]byte{proto.ServerPong}); err != nil {
				return
			}
		}
	}()
	return listenerNode(listener)
}
