package ossx

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/aliyun/alibabacloud-oss-go-sdk-v2/oss"
	"github.com/aliyun/credentials-go/credentials"
	"github.com/bpcoder16/pixiu/logit"
)

func TestDeleteObject(t *testing.T) {
	const key = "配置/旧文件 +#.json"
	var calls atomic.Int32
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.Method != http.MethodDelete || r.URL.Path != "/dict-bucket/"+key || r.URL.RawQuery != "" {
			t.Errorf("删除请求错误: %s %s", r.Method, r.URL)
		}
		w.Header().Set("x-oss-request-id", "delete-id")
		w.WriteHeader(http.StatusNoContent)
	}))
	defer s.Close()
	buf := captureLogs(t)
	c := newTestClient(t, testConfig(s.URL), OptLogRequests(true))
	for range 2 {
		buf.Reset()
		if err := c.DeleteObject(t.Context(), key); err != nil {
			t.Fatal(err)
		}
		var record map[string]any
		if err := json.Unmarshal(buf.Bytes(), &record); err != nil {
			t.Fatal(err)
		}
		details := record[logit.DownstreamDetailsKey].(map[string]any)
		if details["operation"] != "DeleteObject" || details["key"] != key || details["status"] != float64(http.StatusNoContent) || details["request_id"] != "delete-id" {
			t.Fatalf("删除日志缺少请求或响应信息: %v", record)
		}
	}
	if calls.Load() != 2 {
		t.Fatalf("两次删除应发送两次请求，实际 %d 次", calls.Load())
	}
}

func TestDeleteObjectServiceError(t *testing.T) {
	for _, tc := range []struct {
		status int
		code   string
	}{
		{http.StatusForbidden, "AccessDenied"},
		{http.StatusNotFound, "NoSuchBucket"},
	} {
		t.Run(tc.code, func(t *testing.T) {
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(tc.status)
				fmt.Fprintf(w, "<Error><Code>%s</Code><RequestId>delete-id</RequestId></Error>", tc.code)
			}))
			defer s.Close()
			c := newTestClient(t, testConfig(s.URL))
			err := c.DeleteObject(t.Context(), "config.json")
			serviceErr, ok := errors.AsType[*oss.ServiceError](err)
			if !ok || serviceErr.Code != tc.code || serviceErr.StatusCode != tc.status || errors.Is(err, ErrObjectNotFound) {
				t.Fatalf("应保留 OSS 删除错误 %s: %v", tc.code, err)
			}
		})
	}
}

func TestDeleteObjectServiceErrorLog(t *testing.T) {
	for _, tc := range []struct {
		name     string
		headerID string
		wantID   string
	}{
		{"冲突时优先响应头", "header-id", "header-id"},
		{"缺少响应头时使用服务错误", "", "body-id"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				if tc.headerID != "" {
					w.Header().Set("x-oss-request-id", tc.headerID)
				}
				w.WriteHeader(http.StatusBadGateway)
				fmt.Fprint(w, `{"StatusCode":404,"RequestId":"body-id","Code":"ServiceUnavailable"}`)
			}))
			defer s.Close()
			buf := captureLogs(t)
			c := newTestClient(t, testConfig(s.URL), OptLogRequests(true))
			err := c.DeleteObject(t.Context(), "old.json")
			if _, ok := errors.AsType[*oss.ServiceError](err); !ok {
				t.Fatalf("应保留 SDK 服务错误: %v", err)
			}
			var record map[string]any
			if err := json.Unmarshal(buf.Bytes(), &record); err != nil {
				t.Fatal(err)
			}
			details := record[logit.DownstreamDetailsKey].(map[string]any)
			if record["level"] != "ERROR" || details["status"] != float64(http.StatusBadGateway) ||
				details["request_id"] != tc.wantID || details["error_code"] != "ServiceUnavailable" {
				t.Fatalf("结果日志应按实际 HTTP 状态分级并保留请求标识及服务错误码: %v", record)
			}
		})
	}
}

func TestDeleteObjectInvalidResponseHeader(t *testing.T) {
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("x-oss-request-id", "delete-id")
		w.Header().Set("x-oss-delete-marker", "invalid")
		w.WriteHeader(http.StatusNoContent)
	}))
	defer s.Close()
	buf := captureLogs(t)
	c := newTestClient(t, testConfig(s.URL), OptLogRequests(true))
	err := c.DeleteObject(t.Context(), "old.json")
	if sdkErr, ok := errors.AsType[*oss.ClientError](err); !ok || sdkErr.Code != "UnmarshalOutputFail" {
		t.Fatalf("应保留 SDK 响应解析错误: %v", err)
	}
	var record map[string]any
	if err := json.Unmarshal(buf.Bytes(), &record); err != nil {
		t.Fatal(err)
	}
	details := record[logit.DownstreamDetailsKey].(map[string]any)
	if record["level"] != "ERROR" || details["error_code"] != "client_error" || details["status"] != float64(http.StatusNoContent) || details["request_id"] != "delete-id" {
		t.Fatalf("删除响应解析失败时应记录实际状态和请求标识: %v", record)
	}
}

func TestHeadAndPresign(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.Method != "HEAD" {
			t.Errorf("method=%s", r.Method)
		}
		switch {
		case strings.HasSuffix(r.URL.Path, "missing.json"):
			w.Header().Set("x-oss-request-id", "missing-id")
			w.WriteHeader(404)
		case strings.HasSuffix(r.URL.Path, "denied.json"):
			w.WriteHeader(403)
		default:
			w.Header().Set("Content-Length", "12")
			w.Header().Set("Content-Type", "application/json")
		}
	}))
	defer server.Close()
	c := newTestClient(t, testConfig(server.URL))
	info, err := c.HeadObject(context.Background(), "config/a.json")
	if err != nil || info.ContentLength != 12 || info.ContentType != "application/json" {
		t.Fatalf("head=%+v err=%v", info, err)
	}
	if _, err = c.HeadObject(context.Background(), "missing.json"); !errors.Is(err, ErrObjectNotFound) {
		t.Fatalf("missing: %v", err)
	}
	if _, err = c.HeadObject(context.Background(), "denied.json"); err == nil || errors.Is(err, ErrObjectNotFound) {
		t.Fatalf("denied: %v", err)
	}
	const ttl = 5 * time.Minute
	signed, err := c.PresignGetObject(context.Background(), "配置/a +.json", ttl)
	if err != nil {
		t.Fatal(err)
	}
	u, err := url.Parse(signed)
	if err != nil || u.Path != "/dict-bucket/配置/a +.json" || u.Query().Get("x-oss-signature") == "" {
		t.Fatalf("invalid presigned URL: %v", err)
	}
	// 签名过程可能跨秒，精确秒数由 TestPresignExpiryAndCancellation 在模拟时钟下验证。
	expires, err := strconv.Atoi(u.Query().Get("x-oss-expires"))
	if err != nil || expires <= 0 || expires > int(ttl/time.Second) {
		t.Fatalf("预签名有效期异常，秒数 %d，错误 %v", expires, err)
	}
	if calls.Load() != 3 {
		t.Fatal("presign made a network request")
	}
	if _, err = c.PresignGetObject(context.Background(), "a", 0); err == nil {
		t.Fatal("zero expiry accepted")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err = c.HeadObject(ctx, "a"); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancel: %v", err)
	}
	_ = c.Close()
	if _, err = c.PresignGetObject(context.Background(), "a", time.Minute); !errors.Is(err, ErrClosed) {
		t.Fatalf("closed: %v", err)
	}
}

func TestHeadObjectContentLength(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		length string
	}{
		{"缺少长度", http.StatusOK, ""},
		{"无元数据", http.StatusNoContent, ""},
		{"零字节对象", http.StatusOK, "0"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if tc.length != "" {
					w.Header().Set("Content-Length", tc.length)
				}
				w.WriteHeader(tc.status)
			}))
			defer s.Close()
			c := newTestClient(t, testConfig(s.URL))
			info, err := c.HeadObject(t.Context(), "object")
			if tc.length == "" {
				if err == nil || errors.Is(err, ErrObjectNotFound) {
					t.Fatalf("缺少长度应返回元数据错误: %+v, %v", info, err)
				}
			} else if err != nil || info.ContentLength != 0 {
				t.Fatalf("应接受零字节对象: %+v, %v", info, err)
			}
		})
	}
}

func TestHeadObjectTransportFailure(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		// 模拟网关未返回任何 HTTP 响应就断开连接。
		panic(http.ErrAbortHandler)
	}))
	defer server.Close()
	c := newTestClient(t, testConfig(server.URL))
	_, err := c.HeadObject(t.Context(), "config.json")
	if err == nil || errors.Is(err, ErrObjectNotFound) {
		t.Fatalf("网络错误不能视为对象缺失: %v", err)
	}
}

func TestHeadObjectErrorMapping(t *testing.T) {
	for _, tc := range []struct {
		name      string
		status    int
		code      string
		requestID string
		missing   bool
	}{
		{"gateway", 404, "BadErrorResponse", "", false},
		{"empty HEAD", 404, "BadErrorResponse", "oss-id", true},
		{"missing key", 404, "NoSuchKey", "", true},
		{"missing bucket", 404, "NoSuchBucket", "oss-id", false},
		{"denied", 403, "AccessDenied", "oss-id", false},
		{"server error", 500, "BadErrorResponse", "oss-id", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				if tc.requestID != "" {
					w.Header().Set("x-oss-request-id", tc.requestID)
				}
				if tc.code != "BadErrorResponse" {
					body := fmt.Sprintf("<Error><Code>%s</Code><RequestId>%s</RequestId></Error>", tc.code, tc.requestID)
					w.Header().Set("x-oss-err", base64.StdEncoding.EncodeToString([]byte(body)))
				}
				w.WriteHeader(tc.status)
			}))
			defer server.Close()
			buf := captureLogs(t)
			c := newTestClient(t, testConfig(server.URL), OptLogRequests(true))
			_, err := c.HeadObject(t.Context(), "config.json")
			serviceErr, ok := errors.AsType[*oss.ServiceError](err)
			if !ok || serviceErr.Code != tc.code || serviceErr.StatusCode != tc.status || errors.Is(err, ErrObjectNotFound) != tc.missing {
				t.Fatalf("HEAD 错误分类或 SDK 错误链异常: %v, missing=%t", err, errors.Is(err, ErrObjectNotFound))
			}
			if calls.Load() != 1 {
				t.Fatalf("HEAD 请求次数 = %d", calls.Load())
			}
			var record map[string]any
			if err := json.Unmarshal(buf.Bytes(), &record); err != nil {
				t.Fatal(err)
			}
			details := record[logit.DownstreamDetailsKey].(map[string]any)
			if details["status"] != float64(tc.status) || details["request_id"] != tc.requestID || details["error_code"] != tc.code {
				t.Fatalf("HEAD 结果日志缺少响应信息: %v", details)
			}
		})
	}
}

func TestHeadObjectStatusOverrideMapping(t *testing.T) {
	for _, tc := range []struct {
		name      string
		status    int
		requestID string
		errBody   string
		missing   bool
	}{
		{
			name:      "502 被响应体改为 404 不应误判缺失",
			status:    http.StatusBadGateway,
			requestID: "oss-502",
			errBody:   `<Error><StatusCode>404</StatusCode></Error>`,
			missing:   false,
		},
		{
			name:      "404 被响应体改为 502 仍应判定缺失",
			status:    http.StatusNotFound,
			requestID: "oss-404",
			errBody:   `<Error><StatusCode>502</StatusCode><RequestId></RequestId></Error>`,
			missing:   true,
		},
		{
			name:      "无响应头但错误体含 RequestID 的 404 保持兼容判定缺失",
			status:    http.StatusNotFound,
			requestID: "",
			errBody:   `<Error><RequestId>body-only</RequestId></Error>`,
			missing:   true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if tc.requestID != "" {
					w.Header().Set("x-oss-request-id", tc.requestID)
				}
				w.Header().Set("x-oss-err", base64.StdEncoding.EncodeToString([]byte(tc.errBody)))
				w.WriteHeader(tc.status)
			}))
			defer server.Close()
			c := newTestClient(t, testConfig(server.URL))
			_, err := c.HeadObject(t.Context(), "config.json")
			if _, ok := errors.AsType[*oss.ServiceError](err); !ok {
				t.Fatalf("应保留 SDK 服务错误: %v", err)
			}
			if errors.Is(err, ErrObjectNotFound) != tc.missing {
				t.Fatalf("HeadObject 错误映射不符合实际 HTTP 状态: err=%v, missing=%t, want=%t", err, errors.Is(err, ErrObjectNotFound), tc.missing)
			}
		})
	}
}

type hookCredential struct {
	rotatingCredential
	beforeGet func()
}

func (c *hookCredential) GetCredential() (*credentials.CredentialModel, error) {
	if c.beforeGet != nil {
		c.beforeGet()
	}
	return c.rotatingCredential.GetCredential()
}

func TestPresignExpiryAndCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := testConfig("")
		var calls int
		cfg.Credential = &hookCredential{beforeGet: func() { calls++ }}
		c := newTestClient(t, cfg)
		if _, err := c.PresignGetObject(t.Context(), "", time.Minute); err == nil || calls != 0 {
			t.Fatalf("无效 Key 应在获取凭据前拒绝，调用次数 %d，错误 %v", calls, err)
		}
		for _, tc := range []struct {
			expires time.Duration
			want    string
		}{
			{time.Second, "1"},
			{5 * time.Minute, "300"},
			{12 * time.Hour, "43200"},
		} {
			calls = 0
			signed, err := c.PresignGetObject(t.Context(), "object", tc.expires)
			if err != nil || calls != 1 {
				t.Fatalf("STS 凭据签发 %s 失败，调用次数 %d，错误 %v", tc.expires, calls, err)
			}
			u, err := url.Parse(signed)
			if err != nil || u.Query().Get("x-oss-expires") != tc.want || u.Query().Get("x-oss-security-token") == "" {
				t.Errorf("STS 预签名结果异常: %s", signed)
			}
		}

		// 长期密钥验证 7 天上限边界。
		fixedCfg := testConfig("")
		fixedCfg.Credential = nil
		fixedCfg.AccessKeyID = "id"
		fixedCfg.AccessKeySecret = "secret"
		fixed := newTestClient(t, fixedCfg)
		signed, err := fixed.PresignGetObject(t.Context(), "object", 7*24*time.Hour)
		if err != nil {
			t.Fatalf("长期密钥应允许 7 天有效期，错误 %v", err)
		}
		u, err := url.Parse(signed)
		if err != nil || u.Query().Get("x-oss-expires") != "604800" || u.Query().Get("x-oss-security-token") != "" {
			t.Errorf("长期密钥 7 天预签名结果异常: %s", signed)
		}
		if _, err := fixed.PresignGetObject(t.Context(), "object", 7*24*time.Hour+time.Nanosecond); err == nil {
			t.Fatal("超过 7 天应在本地拒绝")
		}

		// 动态凭据刷新耗时计入有效期；若签名完成时已过期则拒绝返回无效 URL。
		slowCfg := testConfig("")
		slowCfg.Credential = &hookCredential{beforeGet: func() { time.Sleep(2 * time.Second) }}
		slow := newTestClient(t, slowCfg)
		if signed, err := slow.PresignGetObject(t.Context(), "object", time.Second); signed != "" || err == nil {
			t.Fatal("凭据刷新耗时超过有效期时不应返回已失效 URL")
		}
		signed, err = slow.PresignGetObject(t.Context(), "object", 10*time.Second)
		if err != nil {
			t.Fatalf("凭据刷新后仍有剩余有效期时应签发成功: %v", err)
		}
		u, err = url.Parse(signed)
		if err != nil {
			t.Fatal(err)
		}
		if got := u.Query().Get("x-oss-expires"); got != "8" {
			t.Errorf("动态凭据刷新耗时应计入有效期，实际 x-oss-expires=%q", got)
		}

		cause := errors.New("停止签发")
		ctx, cancel := context.WithCancelCause(t.Context())
		defer cancel(nil)
		cancelCfg := testConfig("")
		cancelCfg.Credential = &hookCredential{beforeGet: func() { cancel(cause) }}
		cancelClient := newTestClient(t, cancelCfg)
		signed, err = cancelClient.PresignGetObject(ctx, "object", time.Minute)
		if signed != "" || !errors.Is(err, context.Canceled) || !errors.Is(err, cause) {
			t.Fatalf("获取凭据期间取消应保留标准错误和原因，错误 %v", err)
		}
	})
}
