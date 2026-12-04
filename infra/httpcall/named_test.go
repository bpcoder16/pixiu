package httpcall

import (
	"net/http"
	"strings"
	"testing"

	"github.com/bpcoder16/pixiu/infra/internal/named"
	"github.com/bpcoder16/pixiu/lifecycle"
	"github.com/go-resty/resty/v2"
)

func isolateNamedClients(t *testing.T) {
	t.Helper()
	previous := namedClients
	namedClients = named.New[*Client]("httpcall")
	t.Cleanup(func() {
		_ = CloseAll()
		namedClients = previous
	})
}

func requireNamedPanic(t *testing.T, fn func()) {
	t.Helper()
	defer func() {
		if recover() == nil {
			t.Fatal("期望发生 panic")
		}
	}()
	fn()
}

func TestNamedRegistration(t *testing.T) {
	isolateNamedClients(t)
	if _, err := NewNamed("  "); err == nil {
		t.Fatal("不应接受空白名称")
	}
	if _, err := NewDefault(""); err == nil {
		t.Fatal("默认客户端也需要名称")
	}
	requireNamedPanic(t, func() { Named("orders") })
	orders, err := NewNamed("orders", OptLogRequests(false))
	if err != nil || Named("orders") != orders || orders.logRequests {
		t.Fatalf("命名客户端或选项未生效: %v", err)
	}
	requireNamedPanic(t, func() { Default() })
	if _, err := NewNamed("orders"); err == nil {
		t.Fatal("重复登记成功")
	}
	if _, err := NewDefault("orders"); err == nil || Named("orders") != orders {
		t.Fatal("默认客户端不应覆盖同名实例")
	}
	if client, err := NewDefault("stock", OptCluster(ClusterConfig{})); err == nil || client != nil {
		t.Fatalf("无效集群应返回错误: %v, %v", client, err)
	}
	stock, err := NewDefault("stock")
	if err != nil || Default() != stock || Named("stock") != stock {
		t.Fatalf("构造失败后应能用原名登记默认实例: %v", err)
	}
	if _, err := NewDefault("other"); err == nil || Default() != stock {
		t.Fatal("重复登记替换了默认实例")
	}
}

type closeCountingTransport struct {
	http.RoundTripper
	closes int
}

func (tr *closeCountingTransport) CloseIdleConnections() { tr.closes++ }

func TestNamedLifecycle(t *testing.T) {
	isolateNamedClients(t)
	var stack lifecycle.Stack
	if err := stack.Register(CloseAll); err != nil {
		t.Fatal(err)
	}
	option := func(tr *closeCountingTransport) Option {
		return OptResty(func(r *resty.Client) { r.SetTransport(tr) })
	}
	var orders, stock, independent closeCountingTransport
	local, err := New("orders", option(&independent))
	if err != nil {
		t.Fatal(err)
	}
	defer local.Close()
	if _, err := NewNamed("orders", option(&orders)); err != nil {
		t.Fatal(err)
	}
	if _, err := NewDefault("stock", option(&stock), OptCluster(ClusterConfig{
		BaseURLs: []string{"https://stock.test"},
	})); err != nil {
		t.Fatal(err)
	}
	if err := stack.Close(); err != nil {
		t.Fatal(err)
	}
	if err := CloseAll(); err != nil {
		t.Fatal(err)
	}
	if orders.closes != 1 || stock.closes != 1 || independent.closes != 0 {
		t.Fatalf("关闭次数错误: orders=%d stock=%d independent=%d", orders.closes, stock.closes, independent.closes)
	}
	requireNamedPanic(t, func() { Default() })
	requireNamedPanic(t, func() { Named("orders") })
	if _, err := NewNamed("other"); err == nil {
		t.Fatal("关闭后不应再接受注册")
	}
}

func TestNamedConfigErrors(t *testing.T) {
	isolateNamedClients(t)
	cluster := OptCluster(ClusterConfig{BaseURLs: []string{"https://a.test"}})
	for _, opts := range [][]Option{
		{OptBaseURL("https://a.test"), cluster},
		{cluster, OptBaseURL("https://a.test")},
		{cluster, cluster},
		{OptCluster(ClusterConfig{BaseURLs: []string{"http://a.test", "http://A.test:80"}})},
		{OptResty(func(r *resty.Client) { r.SetRetryCount(1) })},
	} {
		if c, err := NewNamed("orders", opts...); err == nil || c != nil {
			t.Fatalf("无效配置应返回错误: %v, %v", c, err)
		}
	}
	for _, address := range []string{"", "/relative", "ftp://a.test", "http://a.test:0", "https://a.test:65536", "http://a.test:", "https://a.test?q=1", "https://a.test#fragment", "http://user:secret@a.test"} {
		for _, opt := range []Option{OptBaseURL(address), OptCluster(ClusterConfig{BaseURLs: []string{address}})} {
			if c, err := NewNamed("orders", opt); err == nil || c != nil || strings.Contains(err.Error(), "secret") {
				t.Fatalf("应拒绝非法地址且不回显凭据: %v, %v", c, err)
			}
		}
	}
	c, err := NewNamed("orders", OptBaseURL("https://a.test:8443/api"))
	if err != nil || c.Resty().BaseURL != "https://a.test:8443/api" || c.cluster != nil {
		t.Fatalf("构造失败后应允许同名普通客户端登记: %v, %v", c, err)
	}
}

func TestRestyOptionRejectsNil(t *testing.T) {
	isolateNamedClients(t)
	opt := OptResty(nil)
	for _, build := range []func(string, ...Option) (*Client, error){New, NewNamed, NewDefault} {
		client, err := build("orders", opt)
		if client != nil || err == nil || !strings.Contains(err.Error(), "nil resty configure") {
			t.Fatalf("nil 配置回调应返回构造错误: client=%v err=%v", client, err)
		}
	}
	if _, err := NewDefault("orders"); err != nil {
		t.Fatalf("配置失败不应占用名称或默认位置: %v", err)
	}
}
