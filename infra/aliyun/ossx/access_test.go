package ossx

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aliyun/alibabacloud-oss-go-sdk-v2/oss"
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

func TestObjectJSONServiceError(t *testing.T) {
	for _, tc := range []struct {
		name   string
		method string
		status int
		body   string
		code   string
	}{
		{"删除返回空值", http.MethodDelete, 403, "  null\n", "BadErrorResponse"},
		{"上传返回空错误", http.MethodPut, 503, `{"Error": null, "Message":"secret-marker"}`, "BadErrorResponse"},
		{"错误字段重复", http.MethodDelete, 403, `{"Error":{},"error":null}`, "BadErrorResponse"},
		{"HEAD错误头为空值", http.MethodHead, 403, `{"Error":null}`, "BadErrorResponse"},
		{"保留正常嵌套错误", http.MethodPut, 403, `{"Error":{"Code":"AccessDenied","Message":"secret-marker","EC":null}}`, "AccessDenied"},
		{"保留正常顶层错误", http.MethodDelete, 403, `{"Code":"AccessDenied","Message":"secret-marker"}`, "AccessDenied"},
		{"保留含其他空字段的错误码", http.MethodDelete, 403, `{"Code":"AccessDenied","error":null}`, "AccessDenied"},
		{"保留HEAD错误头", http.MethodHead, 404, `{"Error":{"Code":"NoSuchBucket"}}`, "NoSuchBucket"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set("X-Oss-Request-Id", "json-request")
				if r.Method == http.MethodHead {
					w.Header().Set("X-Oss-Err", base64.StdEncoding.EncodeToString([]byte(tc.body)))
				}
				w.WriteHeader(tc.status)
				if r.Method != http.MethodHead {
					_, _ = io.WriteString(w, tc.body)
				}
			}))
			defer server.Close()
			logs := captureLogs(t)
			c := newTestClient(t, testConfig(server.URL), OptLogRequests(true))
			var err error
			switch tc.method {
			case http.MethodDelete:
				err = c.DeleteObject(t.Context(), "object")
			case http.MethodPut:
				_, err = c.PutObject(t.Context(), PutObjectRequest{
					Key:  "object",
					Body: strings.NewReader("payload"),
				})
			case http.MethodHead:
				_, err = c.HeadObject(t.Context(), "object")
			}
			serviceErr, ok := errors.AsType[*oss.ServiceError](err)
			if !ok || serviceErr == nil || serviceErr.StatusCode != tc.status || serviceErr.RequestID != "json-request" ||
				serviceErr.Code != tc.code || errors.Is(err, ErrObjectNotFound) {
				t.Fatalf("JSON 错误应保留服务错误及响应元数据: %v", err)
			}
			if _, ok := errors.AsType[*oss.OperationError](err); !ok {
				t.Fatalf("丢失 SDK 操作错误: %v", err)
			}
			var record map[string]any
			if err := json.Unmarshal(logs.Bytes(), &record); err != nil {
				t.Fatal(err)
			}
			level := "WARN"
			if tc.status >= 500 {
				level = "ERROR"
			}
			details := record[logit.DownstreamDetailsKey].(map[string]any)
			if record["level"] != level || details["status"] != float64(tc.status) || details["request_id"] != "json-request" ||
				details["error_code"] != tc.code || strings.Contains(logs.String(), "secret-marker") {
				t.Fatalf("异常响应的日志元数据或脱敏错误: %v", record)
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
	signed, err := c.PresignGetObject(context.Background(), "配置/a +.json", 5*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	u, err := url.Parse(signed)
	if err != nil || u.Path != "/dict-bucket/配置/a +.json" || u.Query().Get("x-oss-signature") == "" || u.Query().Get("x-oss-expires") != "300" {
		t.Fatalf("invalid presigned URL: %v", err)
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
