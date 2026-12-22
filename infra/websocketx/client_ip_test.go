package websocketx

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gorilla/websocket"
)

func TestSessionClientIP(t *testing.T) {
	const peer = "127.0.0.1"
	trusted := []string{peer, "10.0.0.0/8", "2001:db8::/48"}
	for _, tc := range []struct {
		name                        string
		proxies, forwarded, realIPs []string
		want                        string
	}{
		{"default", nil, []string{"192.0.2.1"}, []string{"192.0.2.2"}, peer},
		{"untrusted", []string{"10.0.0.0/8"}, []string{"192.0.2.1, 10.0.0.1"}, nil, peer},
		{"direct", trusted, nil, nil, peer},
		{"forwarded", trusted, []string{"192.0.2.1"}, []string{"192.0.2.2"}, "192.0.2.1"},
		{"real", trusted, nil, []string{"2001:db8:1::5"}, "2001:db8:1::5"},
		{"multiple lines", trusted, []string{"192.0.2.1", "198.51.100.9, 10.1.0.2, 2001:db8::1"}, nil, "198.51.100.9"},
		{"continue across lines", trusted, []string{"192.0.2.1, 198.51.100.9", "10.1.0.2, 2001:db8::1"}, nil, "198.51.100.9"},
		{"all trusted", trusted, []string{"10.1.0.1, 10.1.0.2"}, nil, "10.1.0.1"},
		{"mapped IPv4", trusted, []string{"::ffff:192.0.2.10"}, nil, "192.0.2.10"},
		{"invalid hop", trusted, []string{"192.0.2.1, unknown, 10.0.0.1"}, []string{"192.0.2.2"}, peer},
		{"empty hop", trusted, []string{"192.0.2.1, "}, nil, peer},
		{"multiple real", trusted, nil, []string{"192.0.2.1", "192.0.2.2"}, peer},
		{"port in real", trusted, nil, []string{"192.0.2.1:80"}, peer},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opened := make(chan *Session, 1)
			proxies := append([]string(nil), tc.proxies...)
			_, server := newTestEndpoint(t, Config{
				TrustedProxies: proxies,
				OnOpen: func(_ context.Context, s *Session) error {
					opened <- s
					return nil
				},
			})
			clear(proxies)
			header := http.Header{}
			for _, value := range tc.forwarded {
				header.Add("X-Forwarded-For", value)
			}
			for _, value := range tc.realIPs {
				header.Add("X-Real-IP", value)
			}
			conn, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http"), header)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			session := await(t, opened)
			if got := session.ClientIP(); got != tc.want {
				t.Errorf("ClientIP() = %q, want %q", got, tc.want)
			}
			if got, want := session.RemoteAddr(), conn.LocalAddr().String(); got != want {
				t.Errorf("RemoteAddr() = %q, want %q", got, want)
			}
		})
	}
}

func TestSetTrustedProxies(t *testing.T) {
	for _, tc := range []struct {
		name              string
		initial, override []string
		want              string
	}{
		{"trusted", nil, []string{"::ffff:127.0.0.1/128"}, "198.51.100.1"},
		{"replace", []string{"127.0.0.1"}, []string{"192.0.2.10"}, "127.0.0.1"},
		{"disable", []string{"127.0.0.1"}, nil, "127.0.0.1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opened := make(chan *Session, 1)
			endpoint, err := New(Config{
				TrustedProxies: tc.initial,
				Authenticate: func(_ context.Context, r *http.Request, clientIP string) (Identity, error) {
					// 已解析的地址不能因认证回调修改请求而变化。
					r.RemoteAddr = "192.0.2.10:8080"
					r.Header.Set("X-Forwarded-For", "192.0.2.99")
					return Identity{Value: clientIP}, nil
				},
				OnOpen: func(_ context.Context, s *Session) error {
					opened <- s
					return nil
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				endpoint.Cancel()
				await(t, endpoint.Done())
			})
			var proxies TrustedProxies
			if tc.override != nil {
				proxies, err = ParseTrustedProxies(tc.override)
				if err != nil {
					t.Fatal(err)
				}
				clear(tc.override)
			}
			endpoint.SetTrustedProxies(proxies)

			// 同一个 Endpoint 直接挂载到不同入口时，认证和会话应使用相同的代理规则。
			for range 2 {
				server := httptest.NewServer(endpoint)
				defer server.Close()
				header := http.Header{"X-Forwarded-For": {"198.51.100.1"}}
				conn, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http"), header)
				if err != nil {
					t.Fatal(err)
				}
				session := await(t, opened)
				if got, ok := endpoint.Get(session.ID()); !ok || got != session {
					t.Error("未在原 Endpoint 中找到会话")
				}
				_ = conn.Close()
				if got := session.Identity().Value; got != tc.want {
					t.Errorf("Authenticate 收到 %q，期望 %q", got, tc.want)
				}
				if got := session.ClientIP(); got != tc.want {
					t.Errorf("ClientIP() = %q, want %q", got, tc.want)
				}
			}
		})
	}
}

func TestAuthenticateRejectsClientIP(t *testing.T) {
	const blocked = "192.0.2.42"
	_, server := newTestEndpoint(t, Config{
		TrustedProxies: []string{"127.0.0.1", "10.0.0.0/8"},
		Authenticate: func(_ context.Context, _ *http.Request, clientIP string) (Identity, error) {
			if clientIP == blocked {
				return Identity{}, errors.New("拒绝此地址")
			}
			return Identity{}, nil
		},
	})
	header := http.Header{"X-Forwarded-For": {"198.51.100.1, " + blocked, "10.0.0.1"}}
	conn, resp, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http"), header)
	if err == nil {
		_ = conn.Close()
		t.Fatal("认证拒绝的 IP 完成了升级")
	}
	if resp == nil || resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("期望 HTTP 401，实际响应 %v，错误 %v", resp, err)
	}
	_ = resp.Body.Close()
}

func TestInvalidTrustedProxies(t *testing.T) {
	for _, value := range []string{"", "localhost", "10.1.0.1:80", "127.0.0.1/33", "fe80::1%eth0", "2001:db8::/129"} {
		proxies := []string{"127.0.0.1", value}
		if _, err := New(Config{TrustedProxies: proxies}); err == nil {
			t.Errorf("New 接受了无效代理 %q", value)
		}
		if _, err := ParseTrustedProxies(proxies); err == nil {
			t.Errorf("ParseTrustedProxies 接受了无效代理 %q", value)
		}
	}
}

func TestClientIPPeer(t *testing.T) {
	proxies, err := ParseTrustedProxies([]string{"2001:db8::/48", "127.0.0.1"})
	if err != nil {
		t.Fatal(err)
	}
	h := http.Header{"X-Forwarded-For": {"192.0.2.42"}}
	for _, tc := range []struct{ remote, want string }{
		{"[2001:db8::7]:443", "192.0.2.42"},
		{"[2001:db8:1::7]:443", "2001:db8:1::7"},
		{"[::ffff:127.0.0.1]:8080", "192.0.2.42"},
		{"not-an-ip:443", ""},
	} {
		if got := proxies.clientIP(tc.remote, h); got != tc.want {
			t.Errorf("peer %q: got %q, want %q", tc.remote, got, tc.want)
		}
	}
}
