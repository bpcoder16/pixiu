package elasticsearchx

import (
	"compress/gzip"
	"context"
	"crypto/tls"
	"encoding/pem"
	"errors"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestResponseConnectionReuse(t *testing.T) {
	// 未压缩的长响应超过 Transport 关闭后尝试排空的范围，能暴露仅读首值的问题。
	padding := strings.Repeat(" ", 320<<10)
	success := `{"count":7}` + padding
	for _, tt := range []struct {
		name     string
		status   int
		encoding string
		body     string
		wantErr  bool
	}{
		{"已知长度", 200, "fixed", success, false},
		{"分块", 200, "chunked", success, false},
		{"压缩", 200, "gzip", success, false},
		{"无效JSON", 200, "fixed", "!" + padding, true},
		{"尾部额外内容", 200, "chunked", success + "!", true},
		{"HTTP错误", 400, "chunked", `{"error":{"type":"bad_request"}}` + padding[:8192], true},
		{"空错误体", 503, "fixed", "", true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var connections atomic.Int32
			server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				if req.URL.Path == "/probe/_count" {
					io.WriteString(w, `{"count":1}`)
					return
				}
				switch tt.encoding {
				case "fixed":
					w.Header().Set("Content-Length", strconv.Itoa(len(tt.body)))
				case "gzip":
					w.Header().Set("Content-Encoding", "gzip")
				}
				w.WriteHeader(tt.status)
				if tt.encoding == "gzip" {
					z := gzip.NewWriter(w)
					io.WriteString(z, tt.body)
					if err := z.Close(); err != nil {
						t.Errorf("写入 gzip 响应: %v", err)
					}
					return
				}
				if tt.encoding == "chunked" {
					w.(http.Flusher).Flush()
				}
				io.WriteString(w, tt.body)
			}))
			server.Config.ConnState = func(_ net.Conn, state http.ConnState) {
				if state == http.StateNew {
					connections.Add(1)
				}
			}
			server.Start()
			defer server.Close()
			httpClient := server.Client()
			httpClient.Transport.(*http.Transport).MaxConnsPerHost = 1
			c := newLoggingTestClient(t, func(req *http.Request) (*http.Response, error) {
				req.URL.Scheme = "http"
				req.URL.Host = server.Listener.Addr().String()
				return httpClient.Do(req)
			})
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			n, err := c.Count(ctx, "products", map[string]any{})
			if tt.wantErr {
				if err == nil || n != 0 {
					t.Errorf("无效响应被采信: count=%d err=%v", n, err)
				}
			} else if err != nil || n != 7 {
				t.Errorf("首个请求结果不符: count=%d err=%v", n, err)
			}
			if tt.status >= 400 {
				var httpErr *HTTPError
				if !errors.As(err, &httpErr) || httpErr.Status != tt.status {
					t.Errorf("丢失 HTTP 状态码 %d: %v", tt.status, err)
				}
			}
			if n, err := c.Count(ctx, "probe", map[string]any{}); err != nil || n != 1 {
				t.Fatalf("后续请求失败: count=%d err=%v", n, err)
			}
			if got := connections.Load(); got != 1 {
				t.Errorf("响应处理后未复用连接: connections=%d", got)
			}
		})
	}
}

func TestNewTransportRejectsEmptyHostname(t *testing.T) {
	for _, address := range []string{"http://:9200", "https://:9200"} {
		t.Run(address, func(t *testing.T) {
			transport, err := NewTransport(Config{
				Name:      "search",
				Addresses: []string{address},
			})
			if transport != nil {
				transport.CloseIdleConnections()
			}
			if transport != nil || err == nil || err.Error() != "elasticsearchx: invalid address" {
				t.Fatalf("空主机名未被拒绝: transport=%v err=%v", transport, err)
			}
		})
	}
}

func TestNewTransportIgnoresInheritedTLSDialers(t *testing.T) {
	original := http.DefaultTransport
	t.Cleanup(func() { http.DefaultTransport = original })
	for _, mode := range []string{"DialTLS", "DialTLSContext"} {
		t.Run(mode, func(t *testing.T) {
			server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				w.WriteHeader(http.StatusOK)
			}))
			server.Config.ErrorLog = log.New(io.Discard, "", 0)
			server.StartTLS()
			defer server.Close()

			base := original.(*http.Transport).Clone()
			var calls atomic.Int32
			dial := func(network, address string) (net.Conn, error) {
				calls.Add(1)
				// 模拟全局拨号器跳过验证；ES 的本地配置必须仍能拒绝不可信证书。
				return tls.DialWithDialer(&net.Dialer{Timeout: 5 * time.Second}, network, address, &tls.Config{
					InsecureSkipVerify: true,
				})
			}
			if mode == "DialTLS" {
				base.DialTLS = dial
			} else {
				base.DialTLSContext = func(_ context.Context, network, address string) (net.Conn, error) {
					return dial(network, address)
				}
			}
			http.DefaultTransport = base
			cfg := Config{
				Name:      "search",
				Addresses: []string{server.URL},
			}
			transport, err := NewTransport(cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer transport.CloseIdleConnections()
			client := &http.Client{
				Transport: transport,
				Timeout:   5 * time.Second,
			}
			response, err := client.Get(server.URL)
			if response != nil {
				response.Body.Close()
			}
			var verificationErr *tls.CertificateVerificationError
			if !errors.As(err, &verificationErr) || calls.Load() != 0 {
				t.Fatalf("证书验证被继承拨号器绕过: err=%v calls=%d", err, calls.Load())
			}

			cfg.CACert = pem.EncodeToMemory(&pem.Block{
				Type:  "CERTIFICATE",
				Bytes: server.Certificate().Raw,
			})
			trusted, err := NewTransport(cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer trusted.CloseIdleConnections()
			client.Transport = trusted
			response, err = client.Get(server.URL)
			if err != nil {
				t.Fatalf("配置可信 CA 后无法连接: %v", err)
			}
			response.Body.Close()
			if calls.Load() != 0 || base.DialTLS == nil && base.DialTLSContext == nil {
				t.Fatal("拨号器未被隔离或全局 Transport 被修改")
			}
		})
	}
}

func TestNewTransportTLSVersionPolicy(t *testing.T) {
	original := http.DefaultTransport
	t.Cleanup(func() { http.DefaultTransport = original })
	tests := []struct {
		name          string
		inheritedMin  uint16
		serverVersion uint16
		wantError     bool
	}{
		{
			name:          "拒绝 TLS 1.1",
			inheritedMin:  tls.VersionTLS11,
			serverVersion: tls.VersionTLS11,
			wantError:     true,
		},
		{
			name:          "允许 TLS 1.2",
			inheritedMin:  tls.VersionTLS11,
			serverVersion: tls.VersionTLS12,
		},
		{
			name:          "保留 TLS 1.3 下限",
			inheritedMin:  tls.VersionTLS13,
			serverVersion: tls.VersionTLS12,
			wantError:     true,
		},
		{
			name:          "允许 TLS 1.3",
			inheritedMin:  tls.VersionTLS13,
			serverVersion: tls.VersionTLS13,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				w.WriteHeader(http.StatusOK)
			}))
			server.Config.ErrorLog = log.New(io.Discard, "", 0)
			server.TLS = &tls.Config{
				MinVersion: tt.serverVersion,
				MaxVersion: tt.serverVersion,
			}
			server.StartTLS()
			defer server.Close()
			base := original.(*http.Transport).Clone()
			base.TLSClientConfig = &tls.Config{MinVersion: tt.inheritedMin}
			http.DefaultTransport = base
			transport, err := NewTransport(Config{
				Name:      "search",
				Addresses: []string{server.URL},
				CACert: pem.EncodeToMemory(&pem.Block{
					Type:  "CERTIFICATE",
					Bytes: server.Certificate().Raw,
				}),
			})
			if err != nil {
				t.Fatal(err)
			}
			defer transport.CloseIdleConnections()
			client := &http.Client{
				Transport: transport,
				Timeout:   5 * time.Second,
			}
			response, err := client.Get(server.URL)
			if response != nil {
				response.Body.Close()
			}
			if (err != nil) != tt.wantError {
				t.Fatalf("TLS 版本限制未生效: err=%v wantError=%v", err, tt.wantError)
			}
			if base.TLSClientConfig.MinVersion != tt.inheritedMin {
				t.Fatal("TLS 版本配置修改了全局默认 Transport")
			}
		})
	}
}
