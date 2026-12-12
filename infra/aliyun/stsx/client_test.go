package stsx

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alibabacloud-go/tea/tea"
	"github.com/bpcoder16/pixiu/logit"
)

const successResponse = `{"RequestId":"sts-request","Credentials":{"AccessKeyId":"temporary-id","AccessKeySecret":"temporary-secret","SecurityToken":"temporary-token","Expiration":"2030-01-01T00:00:00Z"}}`

func testConfig(endpoint string) Config {
	return Config{Name: "upload", Region: "cn-shanghai", Endpoint: endpoint, AccessKeyID: "test-id", AccessKeySecret: "test-secret"}
}
func testRequest() AssumeRoleRequest {
	return AssumeRoleRequest{RoleARN: "acs:ram::123456789012:role/upload", Duration: 40 * time.Minute, Policy: `{"Version":"1","Statement":[{"Effect":"Allow","Action":["example:Read"],"Resource":["example-resource"]}]}`}
}
func newTestClient(t *testing.T, cfg Config, opts ...Option) *Client {
	t.Helper()
	c, err := New(cfg, opts...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}
func captureLogs(t *testing.T) *bytes.Buffer {
	t.Helper()
	buf := &bytes.Buffer{}
	logger := logit.MustNew(logit.OptEncoder(logit.DefaultJSONEncoder), logit.OptWriter(logit.NewWriter(buf)))
	old := logit.Default()
	logit.SetDefault(logger)
	t.Cleanup(func() { logit.SetDefault(old); _ = logit.Close(logger) })
	return buf
}

func TestAssumeRoleAndValidation(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		_ = r.ParseForm()
		req := testRequest()
		session := r.Form.Get("RoleSessionName")
		if r.Form.Get("RoleArn") != req.RoleARN || r.Form.Get("DurationSeconds") != "2400" || r.Form.Get("Policy") != req.Policy || (session != "sts-session" && session != "config-upload") {
			t.Error("AssumeRole parameters not preserved")
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, successResponse)
	}))
	defer server.Close()
	c := newTestClient(t, testConfig(server.URL))
	for _, session := range []string{"", "config-upload"} {
		req := testRequest()
		req.SessionName = session
		token, err := c.AssumeRole(context.Background(), req)
		if err != nil || token.AccessKeyID != "temporary-id" || token.AccessKeySecret != "temporary-secret" || token.SecurityToken != "temporary-token" || token.Expiration.IsZero() {
			t.Fatalf("invalid credentials: %v", err)
		}
	}
	for _, mutate := range []func(*AssumeRoleRequest){
		func(r *AssumeRoleRequest) { r.RoleARN = "" },
		func(r *AssumeRoleRequest) { r.RoleARN = "invalid" },
		func(r *AssumeRoleRequest) { r.RoleARN += " " },
		func(r *AssumeRoleRequest) { r.SessionName = "a" },
		func(r *AssumeRoleRequest) { r.SessionName = "invalid+name" },
		func(r *AssumeRoleRequest) { r.Duration = time.Second },
		func(r *AssumeRoleRequest) { r.Duration = 13 * time.Hour },
		func(r *AssumeRoleRequest) { r.Duration += time.Nanosecond },
		func(r *AssumeRoleRequest) { r.Policy = "invalid json" },
		func(r *AssumeRoleRequest) { r.Policy = strings.Repeat(" ", 2049) },
	} {
		req := testRequest()
		mutate(&req)
		if _, err := c.AssumeRole(context.Background(), req); err == nil {
			t.Error("invalid request accepted")
		}
	}
	if calls.Load() != 2 {
		t.Fatal("invalid input made network calls")
	}
}

func TestAssumeRoleConcurrentSessions(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var arrived atomic.Int32
	bothArrived := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		session := r.FormValue("RoleSessionName")
		// 两次签发都到达后才返回各自的令牌，确保同一客户端允许请求同时在途。
		if arrived.Add(1) == 2 {
			close(bothArrived)
		}
		select {
		case <-bothArrived:
		case <-ctx.Done():
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, strings.Replace(successResponse, "temporary-token", session, 1))
	}))
	defer server.Close()
	client := newTestClient(t, testConfig(server.URL))
	var calls sync.WaitGroup
	for _, session := range []string{"upload-a", "upload-b"} {
		calls.Go(func() {
			req := testRequest()
			req.SessionName = session
			got, err := client.AssumeRole(ctx, req)
			if err != nil {
				t.Errorf("会话 %s 签发失败: %v", session, err)
				return
			}
			if got.SecurityToken != session {
				t.Errorf("会话 %s 收到的令牌与请求不符", session)
			}
		})
	}
	calls.Wait()
}

func TestAssumeRoleLogErrorCode(t *testing.T) {
	for _, tc := range []struct {
		name string
		body string
		want string
	}{
		{"缺失", `{"RequestId":"req"}`, "client_error"},
		{"空值", `{"RequestId":"req","Code":null}`, "client_error"},
		{"对象", `{"RequestId":"req","Code":{"Policy":"secret-marker"}}`, "client_error"},
		{"数组", `{"RequestId":"req","code":["secret-marker"]}`, "client_error"},
		{"数字", `{"RequestId":"req","Code":42}`, "client_error"},
		{"异常文本", `{"RequestId":"req","Code":"Error: secret-marker"}`, "client_error"},
		{"正常错误码", `{"RequestId":"req","code":"Forbidden.RAM"}`, "Forbidden.RAM"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logs := captureLogs(t)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusForbidden)
				_, _ = io.WriteString(w, tc.body)
			}))
			defer server.Close()
			c := newTestClient(t, testConfig(server.URL), OptLogRequests(true))
			_, err := c.AssumeRole(t.Context(), testRequest())
			if _, ok := errors.AsType[*tea.SDKError](err); !ok {
				t.Fatalf("应保留 SDK 错误: %v", err)
			}
			var record map[string]any
			if err := json.Unmarshal(logs.Bytes(), &record); err != nil {
				t.Fatal(err)
			}
			details := record[logit.DownstreamDetailsKey].(map[string]any)
			if details["error_code"] != tc.want || details["request_id"] != "req" || strings.Contains(logs.String(), "secret-marker") {
				t.Fatalf("错误码或脱敏不符合预期: %v", record)
			}
		})
	}
}

func TestAssumeRoleFailureLogs(t *testing.T) {
	for _, tc := range []struct {
		name    string
		status  int
		enabled bool
		level   string
	}{
		{"disabled", 403, false, ""}, {"denied", 403, true, "WARN"}, {"unavailable", 503, true, "ERROR"}, {"success", 200, true, "INFO"},
		{"redirect", http.StatusFound, true, "ERROR"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logs := captureLogs(t)
			var calls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				w.Header().Set("Content-Type", "application/json")
				if tc.status == http.StatusFound {
					w.Header().Set("Location", "/redirect")
				}
				w.WriteHeader(tc.status)
				if tc.status == 200 || tc.status == http.StatusFound {
					_, _ = io.WriteString(w, successResponse)
					return
				}
				_, _ = io.WriteString(w, `{"Code":"AccessDenied","Message":"sensitive-temporary-secret","RequestId":"review-sts-id"}`)
			}))
			defer server.Close()
			c := newTestClient(t, testConfig(server.URL), OptLogRequests(tc.enabled))
			ctx := logit.NewRequestScope(context.Background())
			got, err := c.AssumeRole(ctx, testRequest())
			if tc.status >= 400 {
				sdkErr, ok := errors.AsType[*tea.SDKError](err)
				if !ok || tea.StringValue(sdkErr.Code) != "AccessDenied" {
					t.Fatalf("lost SDK error: %v", err)
				}
			} else if tc.status == http.StatusFound {
				if err == nil || got != (Credentials{}) {
					t.Fatal("重定向响应不得作为有效凭据返回")
				}
			} else if err != nil {
				t.Fatal(err)
			}
			if calls.Load() != 1 {
				t.Fatal("unexpected retry")
			}
			if !tc.enabled && logs.Len() != 0 {
				t.Fatal("logging disabled")
			}
			if tc.enabled {
				var record map[string]any
				if err := json.Unmarshal(logs.Bytes(), &record); err != nil {
					t.Fatal(err)
				}
				details := record[logit.DownstreamDetailsKey].(map[string]any)
				code, rid := "AccessDenied", "review-sts-id"
				if tc.status == 200 {
					code, rid = "", "sts-request"
				} else if tc.status == http.StatusFound {
					code, rid = "client_error", ""
				}
				if details["error_code"] != code || details["request_id"] != rid || details["status"] != float64(tc.status) || record["level"] != tc.level || record["msg"] != "AliyunSTS" {
					t.Errorf("incorrect metadata: %v", record)
				}
				for _, secret := range []string{"temporary-secret", "temporary-token", "test-secret", "example-resource"} {
					if strings.Contains(logs.String(), secret) {
						t.Fatal("sensitive log")
					}
				}
			}
			logs.Reset()
			logit.InfoDuration(ctx, "done")
			if !strings.Contains(logs.String(), "AliyunSTS_upload_1_duration_ms") {
				t.Fatal("missing downstream duration")
			}
		})
	}
}

func TestSlowLogThresholdBoundary(t *testing.T) {
	buf := captureLogs(t)
	cfg := testConfig("")
	cfg.SlowThreshold = 25 * time.Millisecond
	client := newTestClient(t, cfg, OptLogRequests(true))
	for _, tc := range []struct {
		duration time.Duration
		level    string
	}{
		{duration: cfg.SlowThreshold, level: "INFO"},
		{duration: cfg.SlowThreshold + time.Nanosecond, level: "WARN"},
	} {
		buf.Reset()
		client.finish(context.Background(), "AssumeRole", "rid", 200, nil, tc.duration)
		var record map[string]any
		if err := json.Unmarshal(buf.Bytes(), &record); err != nil {
			t.Fatal(err)
		}
		if record["level"] != tc.level {
			t.Errorf("耗时 %v，级别 = %v，预期 %s", tc.duration, record["level"], tc.level)
		}
	}
}

func TestAssumeRoleTimeoutAndClose(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = io.Copy(io.Discard, r.Body); <-r.Context().Done() }))
	defer server.Close()
	cfg := testConfig(server.URL)
	cfg.RequestTimeout = 40 * time.Millisecond
	c := newTestClient(t, cfg)
	if _, err := c.AssumeRole(context.Background(), testRequest()); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("timeout: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := c.AssumeRole(ctx, testRequest()); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancel: %v", err)
	}
	if _, err := c.AssumeRole(nil, testRequest()); err == nil {
		t.Fatal("nil context accepted")
	}
	_ = c.Close()
	_ = c.Close()
	if _, err := c.AssumeRole(context.Background(), testRequest()); !errors.Is(err, ErrClosed) {
		t.Fatalf("closed: %v", err)
	}
}

func TestAssumeRoleInvalidResponse(t *testing.T) {
	for _, body := range []string{`{}`, `{"Credentials":{}}`, strings.Replace(successResponse, "2030-01-01T00:00:00Z", "2000-01-01T00:00:00Z", 1), strings.Replace(successResponse, "temporary-token", "", 1)} {
		t.Run(body, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, body)
			}))
			defer server.Close()
			c := newTestClient(t, testConfig(server.URL))
			if _, err := c.AssumeRole(context.Background(), testRequest()); err == nil {
				t.Fatal("invalid credentials accepted")
			}
		})
	}
}

func TestConfigValidation(t *testing.T) {
	for _, mutate := range []func(*Config){
		func(c *Config) { c.Name = " " }, func(c *Config) { c.Region = "" },
		func(c *Config) { c.Region = "cn%invalid" },
		func(c *Config) { c.Region = "cn/invalid" }, func(c *Config) { c.RequestTimeout = -1 }, func(c *Config) { c.SlowThreshold = -1 },
		func(c *Config) { c.AccessKeyID = "" }, func(c *Config) { c.AccessKeySecret = "" },
		func(c *Config) { c.Endpoint = "https://user:secret@host" }, func(c *Config) { c.Endpoint = "https://host/path" }, func(c *Config) { c.Endpoint = "https://host/?secret=1" }, func(c *Config) { c.Endpoint = "https://host/#secret" }, func(c *Config) { c.Endpoint = "ftp://host" },
	} {
		cfg := testConfig("")
		mutate(&cfg)
		c, err := New(cfg)
		if err == nil {
			_ = c.Close()
			t.Error("invalid configuration accepted")
		}
	}
	c := newTestClient(t, testConfig(""))
	if c.requestTimeout != 60*time.Second || c.slowThreshold != 500*time.Millisecond {
		t.Fatal("incorrect defaults")
	}
}
