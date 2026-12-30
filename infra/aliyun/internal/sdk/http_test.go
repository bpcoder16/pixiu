package sdk

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestHTTPClientIdleConnectionsPerHost(t *testing.T) {
	original := http.DefaultTransport
	t.Cleanup(func() { http.DefaultTransport = original })
	for _, configured := range []int{0, -1, 3, 20} {
		base := original.(*http.Transport).Clone()
		base.MaxIdleConnsPerHost = configured
		http.DefaultTransport = base
		_, transport, err := NewHTTPClient()
		if err != nil {
			t.Fatal(err)
		}
		transport.CloseIdleConnections()
		want := configured
		if configured == 0 {
			want = 10
		}
		if transport.MaxIdleConnsPerHost != want || base.MaxIdleConnsPerHost != configured {
			t.Errorf("每主机空闲连接上限：宿主配置 %d，构造后宿主 %d，客户端 %d，期望 %d", configured, base.MaxIdleConnsPerHost, transport.MaxIdleConnsPerHost, want)
		}
	}
}

func TestHTTPClientIsolationAndTLS(t *testing.T) {
	original := http.DefaultTransport
	t.Cleanup(func() { http.DefaultTransport = original })
	base := original.(*http.Transport).Clone()
	base.TLSClientConfig = &tls.Config{
		InsecureSkipVerify: true,
		MinVersion:         tls.VersionTLS10,
	}
	base.DialTLS = func(string, string) (net.Conn, error) {
		t.Error("不得使用绕过证书校验的 TLS 拨号")
		return nil, errors.New("unexpected DialTLS")
	}
	base.DialTLSContext = func(context.Context, string, string) (net.Conn, error) {
		t.Error("不得使用绕过证书校验的 TLS 拨号")
		return nil, errors.New("unexpected DialTLSContext")
	}
	http.DefaultTransport = base
	client, first, err := NewHTTPClient()
	if err != nil {
		t.Fatal(err)
	}
	defer first.CloseIdleConnections()
	_, second, err := NewHTTPClient()
	if err != nil {
		t.Fatal(err)
	}
	defer second.CloseIdleConnections()
	if client.Transport != first || first == base || first == second || first.TLSClientConfig == base.TLSClientConfig || first.TLSClientConfig == second.TLSClientConfig {
		t.Fatal("客户端必须持有独立连接池和 TLS 配置")
	}
	if first.TLSClientConfig.InsecureSkipVerify || first.TLSClientConfig.MinVersion != tls.VersionTLS12 || first.DialTLS != nil || first.DialTLSContext != nil {
		t.Fatal("TLS 安全下限未生效")
	}
	if !base.TLSClientConfig.InsecureSkipVerify || base.TLSClientConfig.MinVersion != tls.VersionTLS10 || base.DialTLS == nil || base.DialTLSContext == nil {
		t.Fatal("不得修改默认 Transport")
	}
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		t.Error("不可信证书不应通过校验")
	}))
	server.Config.ErrorLog = log.New(io.Discard, "", 0)
	server.StartTLS()
	defer server.Close()
	if response, err := client.Get(server.URL); err == nil {
		_ = response.Body.Close()
		t.Fatal("不得继承跳过证书校验的设置")
	}
	base.TLSClientConfig.MinVersion = tls.VersionTLS13
	_, strict, err := NewHTTPClient()
	if err != nil {
		t.Fatal(err)
	}
	defer strict.CloseIdleConnections()
	if strict.TLSClientConfig.MinVersion != tls.VersionTLS13 {
		t.Fatal("不得降低更严格的 TLS 下限")
	}
}

func TestHTTPClientDoesNotRedirect(t *testing.T) {
	var forwarded atomic.Int32
	target := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		forwarded.Add(1)
	}))
	defer target.Close()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL, http.StatusFound)
	}))
	defer server.Close()
	client, transport, err := NewHTTPClient()
	if err != nil {
		t.Fatal(err)
	}
	defer transport.CloseIdleConnections()
	response, err := client.Get(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusFound || forwarded.Load() != 0 {
		t.Fatal("不得将签名请求自动转发给重定向目标")
	}
}

func TestHTTPClientConnectionReuse(t *testing.T) {
	t.Run("http1", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		const concurrency = 6
		var arrived atomic.Int32
		var mu sync.Mutex
		release := make(chan struct{})
		addrs := make(map[string]struct{})
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			addrs[r.RemoteAddr] = struct{}{}
			wait := release
			mu.Unlock()
			if r.URL.Path == "/burst" {
				if arrived.Add(1) == concurrency {
					close(wait)
				}
				select {
				case <-wait:
				case <-r.Context().Done():
					return
				case <-ctx.Done():
					return
				}
			}
			w.WriteHeader(http.StatusOK)
		}))
		defer server.Close()
		client, transport, err := NewHTTPClient()
		if err != nil {
			t.Fatal(err)
		}
		defer transport.CloseIdleConnections()

		runBurst := func() int32 {
			arrived.Store(0)
			mu.Lock()
			release = make(chan struct{})
			mu.Unlock()
			var reused atomic.Int32
			var wg sync.WaitGroup
			for range concurrency {
				wg.Go(func() {
					reqCtx := httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
						GotConn: func(info httptrace.GotConnInfo) {
							if info.Reused {
								reused.Add(1)
							}
						},
					})
					req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, server.URL+"/burst", nil)
					if err != nil {
						t.Error(err)
						return
					}
					resp, err := client.Do(req)
					if err != nil {
						t.Error(err)
						return
					}
					_, _ = io.Copy(io.Discard, resp.Body)
					_ = resp.Body.Close()
				})
			}
			wg.Wait()
			return reused.Load()
		}

		runBurst()
		mu.Lock()
		before := len(addrs)
		mu.Unlock()
		if before != concurrency {
			t.Fatalf("首批并发连接数 = %d，期望 %d", before, concurrency)
		}
		// 等待各连接在读协程归还空闲池，避免调度窗口造成偶发抖动。
		time.Sleep(20 * time.Millisecond)
		// 再次并发发起同数量请求，应复用超过 Go 默认值 2 条的空闲连接。
		if reused := runBurst(); reused <= http.DefaultMaxIdleConnsPerHost {
			t.Fatalf("HTTP/1.1 空闲连接复用数 = %d，未超过默认值 %d", reused, http.DefaultMaxIdleConnsPerHost)
		}
	})

	t.Run("http2", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		var mu sync.Mutex
		addrs := make(map[string]struct{})
		var protoMajor atomic.Int32
		server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			protoMajor.Store(int32(r.ProtoMajor))
			mu.Lock()
			addrs[r.RemoteAddr] = struct{}{}
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
		}))
		server.EnableHTTP2 = true
		server.StartTLS()
		defer server.Close()
		client, transport, err := NewHTTPClient()
		if err != nil {
			t.Fatal(err)
		}
		defer transport.CloseIdleConnections()
		pool := x509.NewCertPool()
		pool.AddCert(server.Certificate())
		transport.TLSClientConfig.RootCAs = pool
		for range 4 {
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, server.URL, nil)
			if err != nil {
				t.Fatal(err)
			}
			resp, err := client.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
		}
		mu.Lock()
		count := len(addrs)
		mu.Unlock()
		if protoMajor.Load() != 2 || count != 1 {
			t.Fatalf("HTTP/2 应复用单连接：proto=%d, conns=%d", protoMajor.Load(), count)
		}
	})
}
