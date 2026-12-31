package elasticsearchx_test

import (
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bpcoder16/pixiu/infra/elasticsearchx"
	v7 "github.com/bpcoder16/pixiu/infra/elasticsearchx/v7"
	v8 "github.com/bpcoder16/pixiu/infra/elasticsearchx/v8"
	v9 "github.com/bpcoder16/pixiu/infra/elasticsearchx/v9"
)

var versionFactories = []struct {
	major int
	open  func(elasticsearchx.Config, ...elasticsearchx.Option) (*elasticsearchx.Client, error)
}{
	{7, v7.New},
	{8, v8.New},
	{9, v9.New},
}

func TestVersionFactoriesReuseConnection(t *testing.T) {
	for _, factory := range versionFactories {
		t.Run(fmt.Sprint(factory.major), func(t *testing.T) {
			var connections, updates, deletes atomic.Int32
			// 让 JSON 后的合法空白超出解码器首次读取的范围。
			padding := strings.Repeat(" ", 8<<10)
			server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				w.Header().Set("X-Elastic-Product", "Elasticsearch")
				switch req.URL.EscapedPath() {
				case "/":
					fmt.Fprintf(w, `{"version":{"number":"%d.17.10","build_flavor":"default"},"tagline":"You Know, for Search"}`, factory.major)
				case "/products/_count":
					w.Header().Set("Content-Encoding", "gzip")
					w.(http.Flusher).Flush() // 强制 HTTP/1.1 分块传输。
					z := gzip.NewWriter(w)
					fmt.Fprint(z, `{"count":1}`, padding)
					if err := z.Close(); err != nil {
						t.Errorf("写入 gzip 响应: %v", err)
					}
				case "/products/_update/a%2Fb":
					updates.Add(1)
					body, err := io.ReadAll(req.Body)
					if err != nil || req.Method != http.MethodPost || string(body) != `{"doc":{"stock":8}}` {
						t.Errorf("Update 请求错误: method=%s body=%q err=%v", req.Method, body, err)
					}
					fmt.Fprint(w, `{"result":"updated","_shards":{"total":1,"successful":1,"failed":0}}`, padding)
				case "/products/_doc/a%2Fb":
					body, err := io.ReadAll(req.Body)
					if err != nil || req.Method != http.MethodDelete || len(body) != 0 {
						t.Errorf("Delete 请求错误: method=%s body=%q err=%v", req.Method, body, err)
					}
					if deletes.Add(1) == 1 {
						fmt.Fprint(w, `{"result":"deleted","_shards":{"total":1,"successful":1,"failed":0}}`, padding)
					} else {
						w.WriteHeader(http.StatusNotFound)
						fmt.Fprint(w, `{"result":"not_found","_shards":{"total":1,"successful":1,"failed":0}}`, padding)
					}
				case "/products/_doc/missing":
					w.WriteHeader(http.StatusNotFound)
					fmt.Fprint(w, `{"found":false}`, padding)
				case "/products/_doc/1":
					fmt.Fprint(w, `{"found":true,"_source":{}}`)
				default:
					t.Errorf("意外请求: %s", req.URL.Path)
				}
			}))
			server.Config.ConnState = func(_ net.Conn, state http.ConnState) {
				if state == http.StateNew {
					connections.Add(1)
				}
			}
			server.Start()
			defer server.Close()
			c, err := factory.open(elasticsearchx.Config{
				Name:      "reuse",
				Addresses: []string{server.URL},
				// 等待已有连接归还，避免并行拨号干扰复用判断。
				MaxConnsPerHost: 1,
			})
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if n, err := c.Count(ctx, "products", map[string]any{}); err != nil || n != 1 {
				t.Fatalf("分块压缩响应: count=%d err=%v", n, err)
			}
			if err := c.Update(ctx, "products", "a/b", map[string]int{"stock": 8}); err != nil {
				t.Fatal(err)
			}
			// 重复删除同一文档，第二次返回已确认文档缺失的 404。
			for range 2 {
				if err := c.Delete(ctx, "products", "a/b"); err != nil {
					t.Fatal(err)
				}
			}
			if updates.Load() != 1 || deletes.Load() != 2 {
				t.Fatalf("写入请求次数错误: update=%d delete=%d", updates.Load(), deletes.Load())
			}
			if _, err := c.Get(ctx, "products", "missing"); err != elasticsearchx.ErrNotFound {
				t.Fatalf("未识别文档缺失: %v", err)
			}
			if _, err := c.Get(ctx, "products", "1"); err != nil {
				t.Fatal(err)
			}
			if got := connections.Load(); got != 1 {
				t.Fatalf("验活和业务请求共建立 %d 条连接，期望复用同一条连接", got)
			}
		})
	}
}

func TestVersionFactoriesUseNodeHostAndRejectClosedOperations(t *testing.T) {
	for _, factory := range versionFactories {
		t.Run(fmt.Sprint(factory.major), func(t *testing.T) {
			var requests atomic.Int32
			var host string
			release := make(chan struct{})
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				requests.Add(1)
				if req.Host != host {
					t.Errorf("请求 Host = %q, want %q", req.Host, host)
					w.WriteHeader(http.StatusMisdirectedRequest)
					return
				}
				w.Header().Set("X-Elastic-Product", "Elasticsearch")
				w.Header().Set("Content-Type", "application/json")
				if req.URL.Path == "/" {
					fmt.Fprintf(w, `{"version":{"number":"%d.17.10","build_flavor":"default"},"tagline":"You Know, for Search"}`, factory.major)
					return
				}
				if req.URL.Path == "/blocked/_count" {
					select {
					case <-req.Context().Done():
					case <-release:
					}
					return
				}
				fmt.Fprint(w, `{"count":1}`)
			}))
			defer server.Close()
			defer close(release)
			host = strings.TrimPrefix(server.URL, "http://")
			c, err := factory.open(elasticsearchx.Config{
				Name:      "host",
				Addresses: []string{server.URL},
			})
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
			defer cancel()
			if _, err := c.Count(ctx, "blocked", map[string]any{}); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("业务操作未遵守调用方期限: %v", err)
			}
			// 创建期限释放和一次操作超时均不能结束客户端生命周期。
			if _, err := c.Count(context.Background(), "products", map[string]any{}); err != nil {
				t.Fatal(err)
			}
			before := requests.Load()
			if err := c.Close(); err != nil {
				t.Fatal(err)
			}
			if _, err := c.Count(context.Background(), "products", map[string]any{}); err == nil || requests.Load() != before {
				t.Fatalf("关闭后仍执行操作: err=%v requests=%d want=%d", err, requests.Load(), before)
			}
		})
	}
}

func TestVersionFactoriesUseStartupTimeout(t *testing.T) {
	for _, factory := range versionFactories {
		t.Run(fmt.Sprint(factory.major), func(t *testing.T) {
			release := make(chan struct{})
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				// TCP 已连接仍不返回响应，确保启动期限覆盖拨号后的验活。
				select {
				case <-req.Context().Done():
				case <-release:
				}
			}))
			defer server.Close()
			defer close(release)
			done := make(chan error, 1)
			go func() {
				client, err := factory.open(elasticsearchx.Config{
					Name:           "startup-timeout",
					Addresses:      []string{server.URL},
					StartupTimeout: 50 * time.Millisecond,
				})
				if client != nil {
					_ = client.Close()
					t.Error("验活超时仍返回客户端")
				}
				done <- err
			}()
			select {
			case err := <-done:
				if !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("启动验活未使用配置期限: %v", err)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("启动验活未在配置期限后返回")
			}
		})
	}
}
