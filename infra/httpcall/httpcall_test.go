package httpcall_test

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"testing"
	"testing/iotest"
	"testing/synctest"
	"time"

	"github.com/bpcoder16/pixiu/infra/httpcall"
	"github.com/bpcoder16/pixiu/logit"
	"github.com/go-resty/resty/v2"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func response(req *http.Request, status int) *http.Response {
	return &http.Response{
		StatusCode: status,
		Header:     make(http.Header),
		Body:       io.NopCloser(strings.NewReader(`{"ok":true}`)),
		Request:    req,
	}
}

func newTestClient(t *testing.T, name string, opts ...httpcall.Option) *httpcall.Client {
	t.Helper()
	client, err := httpcall.New(name, opts...)
	if err != nil {
		t.Fatal(err)
	}
	return client
}

func twoNodeCluster() httpcall.Option {
	return httpcall.OptCluster(httpcall.ClusterConfig{
		BaseURLs: []string{"https://example.test", "https://backup.test"},
	})
}

func captureLogs(t *testing.T) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	logger := logit.MustNew(logit.OptEncoder(logit.DefaultJSONEncoder), logit.OptWriter(logit.NewWriter(&buf)))
	old := logit.Default()
	logit.SetDefault(logger)
	t.Cleanup(func() { logit.SetDefault(old) })
	return &buf
}

func captureStderr(t *testing.T, run func()) string {
	t.Helper()
	file, err := os.CreateTemp(t.TempDir(), "stderr-*")
	if err != nil {
		t.Fatal(err)
	}
	old := os.Stderr
	os.Stderr = file
	defer func() {
		os.Stderr = old
		file.Close()
	}()
	run()
	os.Stderr = old
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(file)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

func records(t *testing.T, buf *bytes.Buffer) []map[string]any {
	t.Helper()
	var result []map[string]any
	for _, line := range bytes.Split(bytes.TrimSpace(buf.Bytes()), []byte{'\n'}) {
		var record map[string]any
		if err := json.Unmarshal(line, &record); err != nil {
			t.Fatalf("解析日志 %q: %v", line, err)
		}
		result = append(result, record)
	}
	return result
}

func downstreamDetails(t *testing.T, record map[string]any) map[string]any {
	t.Helper()
	details, ok := record[logit.DownstreamDetailsKey].(map[string]any)
	if !ok {
		t.Fatalf("downstream_details 不是对象: %v", record)
	}
	return details
}

func TestRequestMethodsAndUnifiedLog(t *testing.T) {
	buf := captureLogs(t)
	client := newTestClient(t, "inventory", httpcall.OptBaseURL("https://example.test/"))
	var methods []string
	client.Resty().SetTransport(roundTripFunc(func(req *http.Request) (*http.Response, error) {
		methods = append(methods, req.Method)
		if got := req.Context().Value(testContextKey{}); got != "trace-1" {
			t.Errorf("请求没有继承 context: %v", got)
		}
		if req.Method == http.MethodPost || req.Method == http.MethodPut || req.Method == http.MethodPatch {
			body, err := io.ReadAll(req.Body)
			if err != nil || string(body) != `{"secret":"private-body"}` {
				t.Errorf("%s 请求体 = %q, %v", req.Method, body, err)
			}
		}
		return response(req, http.StatusOK), nil
	}))
	ctx := context.WithValue(context.Background(), testContextKey{}, "trace-1")
	ctx = logit.WithContext(ctx)
	logit.AddField(ctx, logit.Str("trace", "trace-1"))

	requests := []struct {
		method string
		call   func() error
	}{
		{"GET", func() error {
			_, err := client.Request(ctx).Get("/items?token=private-query")
			return err
		}},
		{"POST", func() error {
			_, err := client.Request(ctx).SetBody(`{"secret":"private-body"}`).Post("/items")
			return err
		}},
		{"PUT", func() error {
			_, err := client.Request(ctx).SetBody(`{"secret":"private-body"}`).Put("/items/1")
			return err
		}},
		{"PATCH", func() error {
			_, err := client.Request(ctx).SetBody(`{"secret":"private-body"}`).Patch("/items/1")
			return err
		}},
		{"DELETE", func() error { _, err := client.Request(ctx).Delete("/items/1"); return err }},
		{"HEAD", func() error { _, err := client.Request(ctx).Head("/items/1"); return err }},
		{"OPTIONS", func() error { _, err := client.Request(ctx).Options("/items"); return err }},
	}
	for _, req := range requests {
		if err := req.call(); err != nil {
			t.Fatalf("%s: %v", req.method, err)
		}
	}
	logs := records(t, buf)
	if len(logs) != len(requests) || len(methods) != len(requests) {
		t.Fatalf("发送 %d 次，实际 %d 次，日志 %d 条", len(requests), len(methods), len(logs))
	}
	for i, req := range requests {
		log := logs[i]
		details := downstreamDetails(t, log)
		if methods[i] != req.method || details["method"] != req.method {
			t.Errorf("第 %d 次方法: HTTP=%q 日志=%v", i, methods[i], details["method"])
		}
		if log["msg"] != "HttpCall" {
			t.Errorf("第 %d 条日志消息: %v", i, log["msg"])
		}
		if log["level"] != "INFO" || log[logit.DownstreamTypeKey] != "HttpCall" || log[logit.DownstreamIDKey] != "inventory" || details["status"] != float64(200) || log["trace"] != "trace-1" {
			t.Errorf("第 %d 条日志: %v", i, log)
		}
		if _, ok := log[logit.DownstreamDurationMSKey].(float64); !ok {
			t.Errorf("第 %d 条缺少毫秒耗时: %v", i, log)
		}
		if details["attempt"] != float64(1) {
			t.Errorf("第 %d 条尝试次数: %v", i, details["attempt"])
		}
		if len(details) != 6 || details["err"] != "" {
			t.Errorf("第 %d 条详情字段不完整: %v", i, details)
		}
		if _, old := log["method"]; old {
			t.Errorf("第 %d 条方法仍位于顶层: %v", i, log)
		}
	}
	if url := downstreamDetails(t, logs[0])["url"]; url != "https://example.test/items" {
		t.Errorf("默认摘要应保留主机和路径: %v", url)
	}
	if strings.Contains(buf.String(), "private-body") {
		t.Fatalf("日志意外包含请求体: %s", buf.String())
	}
}

func TestRequestDurationWithMutedResultLogs(t *testing.T) {
	buf := captureLogs(t)
	muted := logit.MustNew(logit.OptMinLevel(logit.FatalLevel), logit.OptWriter(logit.NewWriter(io.Discard)))
	logit.SetNamed(t.Name(), muted)
	t.Cleanup(func() { _ = logit.Close(muted) })
	configure := httpcall.OptResty(func(r *resty.Client) {
		r.SetTransport(roundTripFunc(func(req *http.Request) (*http.Response, error) {
			if req.URL.Path == "/fail" {
				return nil, errors.New("network failed")
			}
			return response(req, http.StatusOK), nil
		}))
	})
	client := newTestClient(t, "inventory", configure)
	payments := newTestClient(t, "payments", configure)
	ctx := logit.WithStart(context.Background())
	for _, client := range []*httpcall.Client{client, payments} {
		if _, err := client.Request(logit.WithLoggerName(ctx, t.Name())).Get("https://example.test/items"); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := client.Request(logit.WithLoggerName(ctx, t.Name())).Get("https://example.test/fail"); err == nil {
		t.Fatal("预期传输错误")
	}
	if buf.Len() != 0 {
		t.Fatalf("禁用结果日志时不应写入默认 Logger: %q", buf.String())
	}
	logit.InfoDuration(ctx, "request done")
	got := records(t, buf)
	if len(got) != 1 {
		t.Fatalf("耗时汇总日志数=%d, want 1: %v", len(got), got)
	}
	for _, key := range []string{
		"HttpCall_inventory_1_duration_ms",
		"HttpCall_payments_2_duration_ms",
		"HttpCall_inventory_3_duration_ms",
	} {
		if _, ok := got[0][key].(float64); !ok {
			t.Errorf("缺少下游耗时 %q: %v", key, got[0])
		}
	}
}

func TestOptLogRequestsKeepsDurationAndRestyDiagnostics(t *testing.T) {
	buf := captureLogs(t)
	client := newTestClient(t, "inventory",
		twoNodeCluster(),
		httpcall.OptLogRequests(false),
		httpcall.OptLogDetails(true),
		httpcall.OptResty(func(r *resty.Client) {
			r.SetTransport(roundTripFunc(func(req *http.Request) (*http.Response, error) {
				switch req.URL.Path {
				case "/bad":
					return response(req, http.StatusServiceUnavailable), nil
				case "/fail":
					return nil, errors.New("dial failed")
				default:
					return response(req, http.StatusOK), nil
				}
			}))
		}),
	)
	defer client.Close()
	ctx := logit.WithStart(context.Background())
	if _, err := client.Request(ctx).Get("/ok"); err != nil {
		t.Fatal(err)
	}
	resp, err := client.Request(ctx).Get("/bad")
	if err != nil || resp.StatusCode() != http.StatusServiceUnavailable {
		t.Fatalf("HTTP 错误状态应原样返回: %v, %v", resp, err)
	}
	stderr := captureStderr(t, func() {
		_, err = client.Request(ctx).Get("/fail")
	})
	if err == nil {
		t.Fatal("传输失败应返回给调用方")
	}
	if !strings.Contains(stderr, `httpcall: name="inventory" level=WARN`) {
		t.Fatalf("关闭请求日志不应关闭 Resty 诊断: %q", stderr)
	}
	if buf.Len() != 0 {
		t.Fatalf("关闭请求日志后不应输出 HttpCall 结果: %q", buf.String())
	}
	logit.InfoDuration(ctx, "request done")
	logs := records(t, buf)
	if len(logs) != 1 || logs[0]["msg"] != "request done" {
		t.Fatalf("请求结束应只输出耗时汇总: %v", logs)
	}
	for _, key := range []string{
		"HttpCall_inventory_1_duration_ms",
		"HttpCall_inventory_2_duration_ms",
		"HttpCall_inventory_3_duration_ms",
	} {
		if _, ok := logs[0][key].(float64); !ok {
			t.Errorf("缺少下游耗时 %q: %v", key, logs[0])
		}
	}
}

func TestResponseProtocolLog(t *testing.T) {
	for _, proto := range []string{"HTTP/1.1", "HTTP/2.0"} {
		t.Run(proto, func(t *testing.T) {
			server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(http.StatusNoContent)
			}))
			server.EnableHTTP2 = proto == "HTTP/2.0"
			server.StartTLS()
			defer server.Close()

			buf := captureLogs(t)
			roots := server.Client().Transport.(*http.Transport).TLSClientConfig.RootCAs
			for _, detailed := range []bool{false, true} {
				buf.Reset()
				client := newTestClient(t, "orders", httpcall.OptLogDetails(detailed),
					httpcall.OptResty(func(r *resty.Client) {
						r.SetTLSClientConfig(&tls.Config{RootCAs: roots})
					}))
				defer client.Close()
				resp, err := client.Request(t.Context()).Get(server.URL)
				if err != nil || resp.Proto() != proto {
					t.Fatalf("期望协商 %s，响应 %v，错误 %v", proto, resp, err)
				}
				details := downstreamDetails(t, records(t, buf)[0])
				if details["response_proto"] != proto {
					t.Errorf("logDetails=%t，期望记录 %s，得到 %v", detailed, proto, details)
				}
			}
		})
	}
}

func TestLogDetailsCapturesRequestAndResponse(t *testing.T) {
	buf := captureLogs(t)
	requestBody := `{"secret":"request"}`
	responseBody := `{"secret":"response"}`
	client := newTestClient(t, "inventory",
		httpcall.OptLogDetails(true),
		httpcall.OptResty(func(r *resty.Client) {
			r.SetTransport(roundTripFunc(func(req *http.Request) (*http.Response, error) {
				body, err := io.ReadAll(req.Body)
				if err != nil || string(body) != requestBody {
					t.Errorf("实际发送的请求体 = %q, %v", body, err)
				}
				resp := response(req, http.StatusCreated)
				resp.Body = io.NopCloser(strings.NewReader(responseBody))
				resp.Header = http.Header{"X-Response": {"one", "two"}}
				resp.ContentLength = int64(len(responseBody))
				resp.Status = "201 Created"
				resp.Proto = "HTTP/1.1"
				return resp, nil
			}))
		}),
	)
	const target = "https://example.test/items?trace=1"
	if _, err := client.Request(context.Background()).
		SetHeader("Authorization", "Bearer token").
		SetBody(requestBody).
		Post(target); err != nil {
		t.Fatal(err)
	}
	logs := records(t, buf)
	if len(logs) != 1 {
		t.Fatalf("详细日志条数 = %d", len(logs))
	}
	details := downstreamDetails(t, logs[0])
	if len(details) != 14 || details["request_body"] != requestBody ||
		details["response_body"] != responseBody ||
		details["final_url"] != target ||
		details["response_status_text"] != "201 Created" ||
		details["response_proto"] != "HTTP/1.1" ||
		details["request_content_length"] != float64(len(requestBody)) ||
		details["response_content_length"] != float64(len(responseBody)) {
		t.Fatalf("详细信息不完整: %v", details)
	}
	requestHeaders, ok := details["request_headers"].(map[string]any)
	if !ok {
		t.Fatalf("请求 Header 不是对象: %v", details["request_headers"])
	}
	authorization, ok := requestHeaders["Authorization"].([]any)
	if !ok || len(authorization) != 1 || authorization[0] != "Bearer token" {
		t.Fatalf("请求 Header 未保留原文: %v", requestHeaders)
	}
	responseHeaders, ok := details["response_headers"].(map[string]any)
	if !ok {
		t.Fatalf("响应 Header 不是对象: %v", details["response_headers"])
	}
	values, ok := responseHeaders["X-Response"].([]any)
	if !ok || len(values) != 2 || values[0] != "one" || values[1] != "two" {
		t.Fatalf("响应 Header 未保留多值: %v", responseHeaders)
	}
}

func TestLogDetailsMissingResponseAndStreamingBody(t *testing.T) {
	t.Run("invalid request", func(t *testing.T) {
		buf := captureLogs(t)
		client := newTestClient(t, "inventory", httpcall.OptLogDetails(true))
		if _, err := client.Request(context.Background()).
			SetFileReader("file", "x.txt", strings.NewReader("x")).
			Get("https://example.test/upload"); err == nil {
			t.Fatal("预期请求构造前校验失败")
		}
		details := downstreamDetails(t, records(t, buf)[0])
		if len(details) != 14 || details["request_body"] != "" ||
			details["request_content_length"] != float64(0) ||
			details["response_body"] != "" {
			t.Fatalf("未构造请求的详细信息默认值: %v", details)
		}
		if headers, ok := details["request_headers"].(map[string]any); !ok || len(headers) != 0 {
			t.Fatalf("未构造请求的 Header 应为空对象: %v", details["request_headers"])
		}
	})

	t.Run("transport error", func(t *testing.T) {
		buf := captureLogs(t)
		client := newTestClient(t, "inventory",
			httpcall.OptLogDetails(true),
			httpcall.OptResty(func(r *resty.Client) {
				r.SetTransport(roundTripFunc(func(*http.Request) (*http.Response, error) {
					return nil, errors.New("dial failed")
				}))
			}),
		)
		if _, err := client.Request(context.Background()).Get("https://example.test/items"); err == nil {
			t.Fatal("预期传输失败")
		}
		details := downstreamDetails(t, records(t, buf)[0])
		if len(details) != 14 || details["request_body"] != "" ||
			details["response_body"] != "" || details["final_url"] != "" ||
			details["response_status_text"] != "" || details["response_proto"] != "" ||
			details["response_content_length"] != float64(0) {
			t.Fatalf("无响应时的详细信息默认值: %v", details)
		}
		if headers, ok := details["response_headers"].(map[string]any); !ok || len(headers) != 0 {
			t.Fatalf("无响应时 Header 应为空对象: %v", details["response_headers"])
		}
	})

	t.Run("streaming response", func(t *testing.T) {
		buf := captureLogs(t)
		client := newTestClient(t, "inventory",
			httpcall.OptLogDetails(true),
			httpcall.OptResty(func(r *resty.Client) {
				r.SetTransport(roundTripFunc(func(req *http.Request) (*http.Response, error) {
					resp := response(req, http.StatusOK)
					resp.Body = io.NopCloser(strings.NewReader("streamed response"))
					resp.ContentLength = int64(len("streamed response"))
					return resp, nil
				}))
			}),
		)
		resp, err := client.Request(context.Background()).
			SetDoNotParseResponse(true).
			Get("https://example.test/items")
		if err != nil {
			t.Fatal(err)
		}
		details := downstreamDetails(t, records(t, buf)[0])
		if details["response_body"] != "" ||
			details["response_content_length"] != float64(len("streamed response")) {
			t.Fatalf("流式响应应保留给业务读取: %v", details)
		}
		body, err := io.ReadAll(resp.RawBody())
		if err != nil || string(body) != "streamed response" {
			t.Fatalf("业务响应流被日志消费: %q, %v", body, err)
		}
		_ = resp.RawBody().Close()
	})
}

func TestRetryPreparationFailureLogsLastURLAndCurrentDetails(t *testing.T) {
	for _, outcome := range []string{"error", "panic"} {
		t.Run(outcome, func(t *testing.T) {
			buf := captureLogs(t)
			failure := errors.New("prepare retry failed")
			const target = "https://example.test/items?trace=1"
			client := newTestClient(t, "inventory",
				twoNodeCluster(),
				httpcall.OptLogDetails(true),
				httpcall.OptResty(func(r *resty.Client) {
					r.SetTimeout(0)
					r.OnBeforeRequest(func(_ *resty.Client, req *resty.Request) error {
						if req.Attempt == 1 {
							return nil
						}
						req.Header = http.Header{"X-Attempt": {"second"}}
						if outcome == "panic" {
							panic(failure)
						}
						return failure
					})
					r.SetTransport(roundTripFunc(func(req *http.Request) (*http.Response, error) {
						return response(req, http.StatusServiceUnavailable), nil
					}))
				}),
			)
			defer client.Close()
			var recovered any
			var err error
			func() {
				defer func() { recovered = recover() }()
				_, err = client.Request(context.Background()).
					SetQueryParam("trace", "1").
					SetHeader("X-Attempt", "first").
					SetBody("first body").
					Post("/items")
			}()
			if outcome == "panic" {
				if recovered != failure {
					t.Fatalf("panic 未保留: %v", recovered)
				}
			} else if recovered != nil || !errors.Is(err, failure) {
				t.Fatalf("准备失败未保留: err=%v panic=%v", err, recovered)
			}
			logs := records(t, buf)
			if len(logs) != 1 || logs[0]["level"] != "ERROR" {
				t.Fatalf("准备失败应恰有一条 Error 日志: %v", logs)
			}
			details := downstreamDetails(t, logs[0])
			// 业务前置回调在第二次路由前失败，日志保留上次实际发送的完整地址。
			if details["url"] != target || details["attempt"] != float64(2) {
				t.Fatalf("重试准备失败应保留上次实际发送的完整 URL: %v", details)
			}
			if details["request_body"] != "" || details["request_content_length"] != float64(0) {
				t.Fatalf("准备失败不应输出上次尝试的请求详情: %v", details)
			}
			headers, ok := details["request_headers"].(map[string]any)
			if !ok || len(headers) != 1 {
				t.Fatalf("准备失败应只使用当前请求 Header: %v", details)
			}
			values, ok := headers["X-Attempt"].([]any)
			if !ok || len(values) != 1 || values[0] != "second" {
				t.Fatalf("准备失败未使用当前请求 Header: %v", headers)
			}
		})
	}
}

func TestRedirectPolicyByTarget(t *testing.T) {
	const location = "https://other.test/final"
	for _, tc := range []struct {
		name   string
		opt    httpcall.Option
		target string
	}{
		{"完整地址", nil, "https://example.test/start"},
		{"基地址", httpcall.OptBaseURL("https://example.test"), "/start"},
		{"集群", twoNodeCluster(), "/start"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls, redirects int
			client := newTestClient(t, "orders", tc.opt, httpcall.OptResty(func(r *resty.Client) {
				r.GetClient().CheckRedirect = func(*http.Request, []*http.Request) error {
					redirects++
					return nil
				}
				r.SetTransport(roundTripFunc(func(req *http.Request) (*http.Response, error) {
					calls++
					if calls == 1 {
						res := response(req, http.StatusTemporaryRedirect)
						res.Header.Set("Location", location)
						return res, nil
					}
					return response(req, http.StatusOK), nil
				}))
			}))
			defer client.Close()
			resp, err := client.Request(t.Context()).SetBody("order").Post(tc.target)
			if err != nil {
				t.Fatal(err)
			}
			if tc.opt == nil {
				if calls != 2 || redirects != 1 || resp.StatusCode() != http.StatusOK {
					t.Fatalf("未指定下游时应保留自定义策略: calls=%d redirects=%d status=%d", calls, redirects, resp.StatusCode())
				}
			} else if calls != 1 || redirects != 0 || resp.StatusCode() != http.StatusTemporaryRedirect || resp.Header().Get("Location") != location {
				t.Fatalf("指定下游后应原样返回重定向响应: calls=%d redirects=%d status=%d", calls, redirects, resp.StatusCode())
			}
		})
	}
}

func TestLogDetailsFinalURLAfterRedirect(t *testing.T) {
	buf := captureLogs(t)
	client := newTestClient(t, "inventory",
		httpcall.OptLogDetails(true),
		httpcall.OptResty(func(r *resty.Client) {
			r.SetTransport(roundTripFunc(func(req *http.Request) (*http.Response, error) {
				if req.URL.Path == "/start" {
					resp := response(req, http.StatusFound)
					resp.Header.Set("Location", "/final")
					return resp, nil
				}
				return response(req, http.StatusOK), nil
			}))
		}),
	)
	if _, err := client.Request(context.Background()).Get("https://example.test/start"); err != nil {
		t.Fatal(err)
	}
	details := downstreamDetails(t, records(t, buf)[0])
	if details["url"] != "https://example.test/start" ||
		details["final_url"] != "https://example.test/final" {
		t.Fatalf("初始和最终 URL: %v", details)
	}
}

func TestRequestUsesContextLoggerName(t *testing.T) {
	var defaultBuf bytes.Buffer
	old := logit.Default()
	logit.SetDefault(logit.MustNew(
		logit.OptEncoder(logit.DefaultJSONEncoder),
		logit.OptWriter(logit.NewWriter(&defaultBuf)),
		logit.OptMinLevel(logit.WarnLevel),
	))
	t.Cleanup(func() { logit.SetDefault(old) })
	var namedBuf bytes.Buffer
	name := t.Name()
	logit.SetNamed(name, logit.MustNew(
		logit.OptEncoder(logit.DefaultJSONEncoder),
		logit.OptWriter(logit.NewWriter(&namedBuf)),
		logit.OptCaller(true),
	))
	client := newTestClient(t, "inventory", httpcall.OptResty(func(r *resty.Client) {
		r.SetTransport(roundTripFunc(func(req *http.Request) (*http.Response, error) {
			if req.URL.Path == "/failure" {
				return nil, errors.New("dial failed")
			}
			if req.URL.Path == "/default" {
				return response(req, http.StatusBadRequest), nil
			}
			return response(req, http.StatusOK), nil
		}))
	}))
	ctx := logit.WithLoggerName(context.Background(), name)
	if _, err := client.Request(ctx).Get("https://example.test/named"); err != nil {
		t.Fatal(err)
	}
	namedLogs := records(t, &namedBuf)
	if len(namedLogs) != 1 || namedLogs[0][logit.DownstreamIDKey] != "inventory" {
		t.Fatalf("命名 Logger 的请求记录: %v", namedLogs)
	}
	caller, _ := namedLogs[0]["caller"].(string)
	if !strings.Contains(caller, "log.go") || strings.Contains(caller, "logit/global.go") {
		t.Fatalf("HTTP 日志 caller = %q", caller)
	}
	if defaultBuf.Len() != 0 {
		t.Fatalf("命名请求意外写入默认 Logger: %q", defaultBuf.String())
	}
	logit.SetNamed(name, logit.MustNew(
		logit.OptEncoder(logit.DefaultJSONEncoder),
		logit.OptWriter(logit.NewWriter(&namedBuf)),
		logit.OptMinLevel(logit.ErrorLevel),
	))
	if _, err := client.Request(ctx).Get("https://example.test/default"); err != nil {
		t.Fatal(err)
	}
	if got := records(t, &namedBuf); len(got) != 1 || defaultBuf.Len() != 0 {
		t.Fatalf("命名 Logger 禁用 Warn 后仍输出: named=%v default=%q", got, defaultBuf.String())
	}
	if _, err := client.Request(context.Background()).Get("https://example.test/default"); err != nil {
		t.Fatal(err)
	}
	if got := records(t, &defaultBuf); len(got) != 1 || got[0][logit.DownstreamIDKey] != "inventory" || got[0]["level"] != "WARN" {
		t.Fatalf("默认 Logger 的请求记录: %v", got)
	}
	if got := records(t, &namedBuf); len(got) != 1 {
		t.Fatalf("默认请求意外写入命名 Logger: %v", got)
	}
	logit.SetDefault(logit.MustNew(
		logit.OptEncoder(logit.DefaultJSONEncoder),
		logit.OptWriter(logit.NewWriter(&defaultBuf)),
		logit.OptMinLevel(logit.FatalLevel),
	))
	if _, err := client.Request(ctx).Get("https://example.test/failure"); err == nil {
		t.Fatal("预期传输失败")
	}
	if got := records(t, &namedBuf); len(got) != 2 || got[1]["level"] != "ERROR" {
		t.Fatalf("命名 Logger 的 Error 记录: %v", got)
	}
}

type testContextKey struct{}

func TestHTTPStatusAndTransportError(t *testing.T) {
	buf := captureLogs(t)
	client := newTestClient(t, "payments")
	var calls int
	client.Resty().SetTransport(roundTripFunc(func(req *http.Request) (*http.Response, error) {
		calls++
		if calls == 1 {
			return response(req, http.StatusBadRequest), nil
		}
		return nil, errors.New("dial failed")
	}))
	resp, err := client.Request(context.Background()).Get("https://example.test/pay")
	if err != nil || resp.StatusCode() != http.StatusBadRequest {
		t.Fatalf("HTTP 400 必须按 Resty 语义返回响应: %v, %v", resp, err)
	}
	_, err = client.Request(context.Background()).Post("https://user:password@example.test/pay?token=private-query")
	if err == nil || !strings.Contains(err.Error(), "dial failed") {
		t.Fatalf("传输错误未返回给业务: %v", err)
	}
	logs := records(t, buf)
	if len(logs) != 2 || logs[0]["level"] != "WARN" || downstreamDetails(t, logs[0])["status"] != float64(400) {
		t.Fatalf("HTTP 错误状态日志: %v", logs)
	}
	if logs[1]["level"] != "ERROR" || downstreamDetails(t, logs[1])["err"] != "transport error" {
		t.Fatalf("传输错误日志: %v", logs[1])
	}
	if details := downstreamDetails(t, logs[1]); len(details) != 6 || details["status"] != float64(0) || details["response_proto"] != "" {
		t.Fatalf("传输错误未包含固定状态字段: %v", details)
	}
}

func TestClusterDurationIncludesBothAttemptsAndLogsOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		buf := captureLogs(t)
		client := newTestClient(t, "inventory", twoNodeCluster())
		defer client.Close()
		var hosts []string
		client.Resty().SetTransport(roundTripFunc(func(req *http.Request) (*http.Response, error) {
			hosts = append(hosts, req.URL.Host)
			time.Sleep(15 * time.Millisecond)
			if len(hosts) == 1 {
				resp := response(req, http.StatusServiceUnavailable)
				resp.Proto = "HTTP/1.1"
				return resp, nil
			}
			resp := response(req, http.StatusOK)
			resp.Proto = "HTTP/2.0"
			return resp, nil
		}))
		if _, err := client.Request(t.Context()).Get("/items"); err != nil {
			t.Fatal(err)
		}
		logs := records(t, buf)
		if strings.Join(hosts, ",") != "example.test,backup.test" || len(logs) != 1 {
			t.Fatalf("实际访问节点 %v，日志 %d 条", hosts, len(logs))
		}
		if downstreamDetails(t, logs[0])["response_proto"] != "HTTP/2.0" {
			t.Fatalf("应记录最终响应的协议: %v", logs[0])
		}
		if downstreamDetails(t, logs[0])["attempt"] != float64(2) || logs[0][logit.DownstreamDurationMSKey] != float64(30) {
			t.Fatalf("应统计两次请求耗时且不额外退避: %v", logs[0])
		}
	})
}

func TestInvalidRequestAndPanicAreLogged(t *testing.T) {
	buf := captureLogs(t)
	client := newTestClient(t, "uploads")
	if _, err := client.Request(context.Background()).SetFileReader("file", "x.txt", strings.NewReader("x")).Get("https://example.test/upload"); err == nil {
		t.Fatal("multipart GET 应为无效请求")
	}
	client.Resty().SetTransport(roundTripFunc(func(*http.Request) (*http.Response, error) {
		panic("transport panic")
	}))
	func() {
		defer func() {
			if recover() == nil {
				t.Error("Resty panic 应继续向业务抛出")
			}
		}()
		_, _ = client.Request(context.Background()).Get("https://example.test/items")
	}()
	logs := records(t, buf)
	if len(logs) != 2 || logs[0]["level"] != "ERROR" || logs[1]["level"] != "ERROR" {
		t.Fatalf("无效请求和 panic 应各记录一条 Error: %v", logs)
	}
	for i, log := range logs {
		if details := downstreamDetails(t, log); len(details) != 6 || details["response_proto"] != "" {
			t.Errorf("第 %d 条错误日志详情字段不完整: %v", i, details)
		}
	}
	invalid := downstreamDetails(t, logs[0])
	if invalid["method"] != "" || invalid["attempt"] != float64(0) ||
		invalid["url"] != "" || invalid["status"] != float64(0) {
		t.Errorf("请求构造前错误的默认值不正确: %v", invalid)
	}
	if message, ok := invalid["err"].(string); !ok || message == "" {
		t.Errorf("请求构造前错误缺少描述: %v", invalid)
	}
}

func TestOptRestySuccessHookPanicLogsOnce(t *testing.T) {
	buf := captureLogs(t)
	client := newTestClient(t, "inventory", httpcall.OptResty(func(r *resty.Client) {
		r.SetTransport(roundTripFunc(func(req *http.Request) (*http.Response, error) {
			return response(req, http.StatusOK), nil
		}))
		r.OnSuccess(func(*resty.Client, *resty.Response) {
			panic("callback failed")
		})
	}))
	ctx := logit.WithStart(context.Background())
	var recovered any
	func() {
		defer func() { recovered = recover() }()
		_, _ = client.Request(ctx).Get("https://example.test/items")
	}()
	if recovered != "callback failed" {
		t.Fatalf("回调 panic 未传给调用方: %v", recovered)
	}

	logs := records(t, buf)
	if len(logs) != 1 || logs[0]["level"] != "ERROR" {
		t.Fatalf("回调 panic 应只记录一条 Error: %v", logs)
	}
	if errText, _ := downstreamDetails(t, logs[0])["err"].(string); errText != "request failed" {
		t.Fatalf("默认摘要缺少回调失败说明: %v", logs[0])
	}
	logit.InfoDuration(ctx, "request done")
	logs = records(t, buf)
	if len(logs) != 2 {
		t.Fatalf("应仅增加一条耗时汇总日志: %v", logs)
	}
	if _, ok := logs[1]["HttpCall_inventory_1_duration_ms"]; !ok {
		t.Fatalf("缺少唯一的 HTTP 下游耗时: %v", logs[1])
	}
	if _, ok := logs[1]["HttpCall_inventory_2_duration_ms"]; ok {
		t.Fatalf("回调 panic 导致同一次调用重复计时: %v", logs[1])
	}
}

func TestRequestContextControlsTimeoutWithinClientMax(t *testing.T) {
	_ = captureLogs(t)
	client := newTestClient(t, "inventory")
	if got := client.Resty().GetClient().Timeout; got != time.Minute {
		t.Fatalf("默认下游最大超时 = %s, 期望 1m", got)
	}
	client.Resty().SetTransport(roundTripFunc(func(req *http.Request) (*http.Response, error) {
		if req.URL.Path == "/slow" {
			<-req.Context().Done()
			return nil, req.Context().Err()
		}
		return response(req, http.StatusOK), nil
	}))

	shortCtx, cancelShort := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancelShort()
	_, err := client.Request(shortCtx).Get("https://example.test/slow")
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("短超时接口应由自身 context 截止: %v", err)
	}

	longCtx, cancelLong := context.WithTimeout(context.Background(), time.Second)
	defer cancelLong()
	resp, err := client.Request(longCtx).Get("https://example.test/fast")
	if err != nil || resp.StatusCode() != http.StatusOK {
		t.Fatalf("同一客户端的另一接口应使用独立截止时间: %v, %v", resp, err)
	}
}

func TestRestyOptionTimeout(t *testing.T) {
	for _, tc := range []struct {
		name string
		set  time.Duration
	}{
		{"custom", 90 * time.Second},
		{"disabled", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := newTestClient(t, "inventory", httpcall.OptResty(func(r *resty.Client) {
				r.SetTimeout(tc.set)
			}))
			if got := client.Resty().GetClient().Timeout; got != tc.set {
				t.Fatalf("最大超时 = %s, 期望 %s", got, tc.set)
			}
		})
	}
}

func TestRestyOptionConfiguresDuringNew(t *testing.T) {
	_ = captureLogs(t)
	configured := false
	var requestURL string
	client := newTestClient(t, "inventory", httpcall.OptBaseURL("https://example.test/"), httpcall.OptResty(func(r *resty.Client) {
		configured = true
		r.SetTransport(roundTripFunc(func(req *http.Request) (*http.Response, error) {
			requestURL = req.URL.String()
			return response(req, http.StatusOK), nil
		}))
	}))
	if !configured {
		t.Fatal("OptResty 未在 New 返回前执行")
	}
	if _, err := client.Request(context.Background()).Get("/items"); err != nil {
		t.Fatal(err)
	}
	if requestURL != "https://example.test/items" {
		t.Fatalf("请求 URL = %q, want https://example.test/items", requestURL)
	}
}

func TestCookieJar(t *testing.T) {
	handler := http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.URL.Path == "/login" {
			w.Header().Set("Set-Cookie", "session=alice; Path=/")
			return
		}
		_, _ = io.WriteString(w, req.Header.Get("Cookie"))
	})
	first := httptest.NewServer(handler)
	defer first.Close()
	// Cookie 不按端口隔离，同一主机上的两个节点能检验集群是否沿用了上次会话。
	second := httptest.NewServer(handler)
	defer second.Close()
	jar, err := cookiejar.New(nil)
	if err != nil {
		t.Fatal(err)
	}
	enableJar := httpcall.OptResty(func(r *resty.Client) {
		r.SetCookieJar(jar)
	})
	for _, tc := range []struct {
		name   string
		target httpcall.Option
		option httpcall.Option
		want   string
	}{
		{"普通客户端默认关闭", httpcall.OptBaseURL(first.URL), nil, ""},
		{"集群默认关闭", httpcall.OptCluster(httpcall.ClusterConfig{
			BaseURLs: []string{first.URL, second.URL},
		}), nil, ""},
		{"显式启用", httpcall.OptBaseURL(first.URL), enableJar, "session=alice"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := newTestClient(t, "session", tc.target, tc.option, httpcall.OptLogRequests(false))
			defer client.Close()
			ctx, cancel := context.WithCancel(t.Context())
			_, err := client.Request(ctx).Get("/login")
			cancel()
			if err != nil {
				t.Fatal(err)
			}
			resp, err := client.Request(t.Context()).Get("/account")
			if err != nil || resp.String() != tc.want {
				t.Fatalf("后续请求 Cookie = %q，期望 %q，错误 %v", resp, tc.want, err)
			}
		})
	}
}

func TestExplicitCookiesWithoutJar(t *testing.T) {
	client := newTestClient(t, "explicit", httpcall.OptLogRequests(false), httpcall.OptResty(func(r *resty.Client) {
		r.SetCookie(&http.Cookie{
			Name:  "client",
			Value: "shared",
		})
		r.SetTransport(roundTripFunc(func(req *http.Request) (*http.Response, error) {
			for name, want := range map[string]string{"client": "shared", "request": "current"} {
				if cookie, err := req.Cookie(name); err != nil || cookie.Value != want {
					t.Errorf("显式 Cookie %s = %v，期望 %q，错误 %v", name, cookie, want, err)
				}
			}
			return response(req, http.StatusOK), nil
		}))
	}))
	defer client.Close()
	_, err := client.Request(t.Context()).SetCookie(&http.Cookie{
		Name:  "request",
		Value: "current",
	}).Get("https://example.test/account")
	if err != nil {
		t.Fatal(err)
	}
}

func TestRequireConfiguredTarget(t *testing.T) {
	requireTarget := httpcall.OptRequireConfiguredTarget()
	if client, err := httpcall.New("orders", requireTarget); err == nil || client != nil {
		t.Fatal("缺少必需的下游地址时应构造失败")
	}
	newTestClient(t, "orders", requireTarget, httpcall.OptBaseURL("https://example.test")).Close()
	newTestClient(t, "orders", twoNodeCluster(), requireTarget).Close()
}

func TestRequestTargetModes(t *testing.T) {
	const base = "https://example.test/api"
	for name, opt := range map[string]httpcall.Option{
		"未配置": nil,
		"基地址": httpcall.OptBaseURL(base),
		"集群":  httpcall.OptCluster(httpcall.ClusterConfig{BaseURLs: []string{base}}),
	} {
		t.Run(name, func(t *testing.T) {
			client := newTestClient(t, "orders", opt, httpcall.OptLogRequests(false))
			defer client.Close()
			var sent string
			client.Resty().SetTransport(roundTripFunc(func(req *http.Request) (*http.Response, error) {
				sent = req.URL.String()
				return response(req, http.StatusOK), nil
			}))
			for _, target := range []string{"/items", "items", base + "/items", "//other.test/items", "ftp://other.test/items"} {
				sent = ""
				_, err := client.Request(t.Context()).Get(target)
				valid := opt == nil && target == base+"/items" || opt != nil && (target == "items" || target == "/items")
				if valid {
					if err != nil || sent != base+"/items" {
						t.Errorf("%q 发送地址 %q，错误 %v", target, sent, err)
					}
				} else if err == nil || sent != "" {
					t.Errorf("%q 应在发送前拒绝，发送地址 %q，错误 %v", target, sent, err)
				}
			}
		})
	}
}

func TestConfiguredTargetAfterRequestCallbacks(t *testing.T) {
	for _, opt := range []httpcall.Option{httpcall.OptBaseURL("https://example.test/api"), twoNodeCluster()} {
		client := newTestClient(t, "orders", opt, httpcall.OptResty(func(r *resty.Client) {
			r.OnBeforeRequest(func(_ *resty.Client, req *resty.Request) error {
				switch req.URL {
				case "/srv":
					req.SetSRV(&resty.SRVRecord{})
				case "/rewrite":
					req.URL = "https://other.test/items"
				}
				return nil
			})
			r.SetTransport(roundTripFunc(func(req *http.Request) (*http.Response, error) {
				if req.URL.Host != "example.test" || !strings.HasSuffix(req.URL.Path, "/https://other.test/items") {
					t.Errorf("请求目标错误: %s", req.URL)
				}
				return response(req, http.StatusOK), nil
			}))
		}))
		t.Cleanup(func() { _ = client.Close() })
		for _, path := range []string{"/srv", "/rewrite"} {
			if _, err := client.Request(t.Context()).Get(path); err == nil {
				t.Errorf("未拒绝回调改写的请求目标 %q", path)
			}
		}
		if _, err := client.Request(t.Context()).SetRawPathParam("path", "https://other.test/items").Get("{path}"); err != nil {
			t.Fatal(err)
		}
	}
}

func TestRejectRestyBaseURL(t *testing.T) {
	base := httpcall.OptBaseURL("https://one.test")
	direct := httpcall.OptResty(func(r *resty.Client) { r.SetBaseURL("https://other.test") })
	for name, opts := range map[string][]httpcall.Option{
		"自定义 Option": {func(c *httpcall.Client) { c.Resty().SetBaseURL("https://other.test") }},
		"直接设置":       {direct},
		"覆盖配置":       {base, direct},
		"先于配置":       {direct, base},
		"重复写入同一地址":   {base, httpcall.OptResty(func(r *resty.Client) { r.SetBaseURL("https://one.test") })},
		"集群":         {twoNodeCluster(), direct},
		"仅改 BaseURL": {httpcall.OptResty(func(r *resty.Client) { r.BaseURL = "https://one.test" })},
		"仅改 HostURL": {httpcall.OptResty(func(r *resty.Client) { r.HostURL = "https://one.test" })},
	} {
		t.Run(name, func(t *testing.T) {
			client, err := httpcall.New("inventory", opts...)
			if err == nil || client != nil || !strings.Contains(err.Error(), "OptBaseURL") {
				t.Fatalf("应提示使用 OptBaseURL: client=%v err=%v", client, err)
			}
		})
	}
}

func TestRejectLateRestyBaseURL(t *testing.T) {
	for name, opt := range map[string]httpcall.Option{
		"普通": nil, "指定地址": httpcall.OptBaseURL("https://one.test/api/"), "集群": twoNodeCluster(),
	} {
		for field, change := range map[string]func(*resty.Client){
			"SetBaseURL": func(r *resty.Client) { r.SetBaseURL("https://other.test") },
			"BaseURL":    func(r *resty.Client) { r.BaseURL = "https://other.test" },
			"HostURL":    func(r *resty.Client) { r.HostURL = "https://other.test" },
		} {
			t.Run(name+"/"+field, func(t *testing.T) {
				client := newTestClient(t, "inventory", opt, httpcall.OptLogRequests(false))
				defer client.Close()
				client.Resty().SetTransport(roundTripFunc(func(*http.Request) (*http.Response, error) {
					t.Fatal("基地址变更后不应进入传输层")
					return nil, nil
				}))
				change(client.Resty())
				req := client.Request(t.Context())
				if _, err := req.Get("/items"); err == nil || !strings.Contains(err.Error(), "OptBaseURL") {
					t.Fatalf("修改基地址后应在发送前返回错误: %v", err)
				}
			})
		}
	}
}

func TestRejectBaseURLAfterRequestCreation(t *testing.T) {
	client := newTestClient(t, "inventory", httpcall.OptLogRequests(false))
	defer client.Close()
	client.Resty().SetTransport(roundTripFunc(func(*http.Request) (*http.Response, error) {
		t.Fatal("基地址变更后不应进入传输层")
		return nil, nil
	}))
	req := client.Request(t.Context())
	client.Resty().HostURL = "https://other.test"
	for _, r := range []*resty.Request{req, client.Resty().R()} {
		if _, err := r.Get("/items"); err == nil || !strings.Contains(err.Error(), "OptBaseURL") {
			t.Fatalf("发送前应拒绝被修改的 HostURL: %v", err)
		}
	}
}

func TestRejectBaseURLBeforeSend(t *testing.T) {
	client := newTestClient(t, "inventory", httpcall.OptLogRequests(false), httpcall.OptResty(func(r *resty.Client) {
		r.SetTransport(roundTripFunc(func(*http.Request) (*http.Response, error) {
			t.Fatal("基地址被修改后不应发送请求")
			return nil, nil
		}))
		r.OnBeforeRequest(func(r *resty.Client, _ *resty.Request) error {
			r.SetBaseURL("https://other.test")
			return nil
		})
	}))
	defer client.Close()
	if _, err := client.Request(t.Context()).Get("/items"); err == nil || !strings.Contains(err.Error(), "OptBaseURL") {
		t.Fatalf("前置回调修改地址后应返回错误: %v", err)
	}
}

func TestCombinedOptionKeepsFirstError(t *testing.T) {
	direct := httpcall.OptResty(func(r *resty.Client) { r.SetBaseURL("https://other.test") })
	clearURL := httpcall.OptResty(func(r *resty.Client) { r.SetBaseURL("") })
	hostOnly := httpcall.OptResty(func(r *resty.Client) { r.HostURL = "https://other.test" })
	for _, tc := range []struct {
		name        string
		first, next httpcall.Option
		want        string
	}{
		{"直接设置地址后清空", direct, clearURL, "OptBaseURL"},
		{"直接设置地址后传入空回调", direct, httpcall.OptResty(nil), "OptBaseURL"},
		{"直接设置 HostURL 后清空", hostOnly, clearURL, "OptBaseURL"},
		{"基地址错误后配置合法集群", httpcall.OptBaseURL("/relative"), twoNodeCluster(), "invalid baseURL"},
		{"集群错误后配置非法基地址", httpcall.OptCluster(httpcall.ClusterConfig{}), httpcall.OptBaseURL("/relative"), "invalid cluster"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			combined := func(c *httpcall.Client) {
				tc.first(c)
				tc.next(c)
				httpcall.OptResty(func(*resty.Client) { t.Error("配置失败后不应再执行回调") })(c)
			}
			client, err := httpcall.New("inventory", combined)
			if client != nil {
				defer client.Close()
			}
			if client != nil || err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("应返回首个配置错误 %q，实际为 %v", tc.want, err)
			}
		})
	}
}

func TestRestyOptionPreservesPanic(t *testing.T) {
	failure := errors.New("configure failed")
	defer func() {
		if got := recover(); got != failure {
			t.Fatalf("应保留配置回调的 panic: %v", got)
		}
	}()
	_, _ = httpcall.New("inventory", httpcall.OptResty(func(*resty.Client) { panic(failure) }))
}

func TestRestyWarningsAndErrorsGoToStderr(t *testing.T) {
	logs := captureLogs(t)
	stderr := captureStderr(t, func() {
		client := newTestClient(t, "inventory", twoNodeCluster(), httpcall.OptResty(func(r *resty.Client) {
			r.SetTransport(roundTripFunc(func(*http.Request) (*http.Response, error) {
				return nil, &url.Error{Op: "Get", URL: "https://user:password@example.test/items?token=private", Err: errors.New("dial failed\nnext line")}
			}))
		}))
		defer client.Close()
		if _, err := client.Request(t.Context()).Get("/items?token=private"); err == nil {
			t.Error("传输失败应返回给调用方")
		}
	})
	if !strings.Contains(stderr, `httpcall: name="inventory" level=WARN`) ||
		!strings.Contains(stderr, `httpcall: name="inventory" level=ERROR`) ||
		!strings.Contains(stderr, "dial failed") {
		t.Fatalf("Resty 诊断日志缺少名称、级别或错误原因: %q", stderr)
	}
	for _, line := range strings.Split(strings.TrimSuffix(stderr, "\n"), "\n") {
		if !strings.HasPrefix(line, `httpcall: name="inventory" level=`) {
			t.Errorf("stderr 出现未标识的物理行: %q", line)
		}
	}
	fullURL := "https://user:password@example.test/items?token=private"
	if !strings.Contains(stderr, fullURL) || strings.Contains(logs.String(), "token=private") {
		t.Fatalf("stderr 应保留原始诊断且结果摘要应去除签名: stderr=%q logit=%q", stderr, logs.String())
	}
	if got := len(records(t, logs)); got != 1 {
		t.Fatalf("logit 结果日志 %d 条, want 1", got)
	}
}

func TestRestyInternalWarningAndDebugOutput(t *testing.T) {
	_ = captureLogs(t)
	stderr := captureStderr(t, func() {
		client := newTestClient(t, "payments", httpcall.OptResty(func(r *resty.Client) {
			r.SetBasicAuth("user", "password").SetDebug(true)
			r.SetTransport(roundTripFunc(func(req *http.Request) (*http.Response, error) {
				return response(req, http.StatusOK), nil
			}))
		}))
		if _, err := client.Request(context.Background()).Get("http://example.test/pay"); err != nil {
			t.Error(err)
		}
	})
	if !strings.Contains(stderr, `httpcall: name="payments" level=WARN`) ||
		!strings.Contains(stderr, "Using Basic Auth in HTTP mode") {
		t.Fatalf("Resty 内部警告未写入 stderr: %q", stderr)
	}
	if strings.Contains(stderr, "RESPONSE") || strings.Contains(stderr, "password") {
		t.Fatalf("Debugf 输出或认证信息泄漏到 stderr: %q", stderr)
	}
	if got := strings.Count(stderr, "\n"); got != 1 {
		t.Fatalf("stderr 诊断日志 %d 行, want 1: %q", got, stderr)
	}
}

func TestClientMaxTimeoutStopsRequestBeforeLongerContext(t *testing.T) {
	_ = captureLogs(t)
	client := newTestClient(t, "inventory", httpcall.OptResty(func(r *resty.Client) {
		r.SetTimeout(30 * time.Millisecond)
	}))
	client.Resty().SetTransport(roundTripFunc(func(req *http.Request) (*http.Response, error) {
		<-req.Context().Done()
		return nil, req.Context().Err()
	}))
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_, err := client.Request(ctx).Get("https://example.test/slow")
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("下游最大超时未终止请求: %v", err)
	}
	if err := ctx.Err(); err != nil {
		t.Fatalf("下游最大超时不应取消调用方 context: %v", err)
	}
}

func TestRequestDeadlineCoversBothNodes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_ = captureLogs(t)
		client := newTestClient(t, "inventory", twoNodeCluster())
		defer client.Close()
		var hosts []string
		client.Resty().SetTransport(roundTripFunc(func(req *http.Request) (*http.Response, error) {
			hosts = append(hosts, req.URL.Host)
			if len(hosts) == 1 {
				time.Sleep(20 * time.Millisecond)
				return response(req, http.StatusBadGateway), nil
			}
			<-req.Context().Done()
			return nil, req.Context().Err()
		}))
		start := time.Now()
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Millisecond)
		defer cancel()
		_, err := client.Request(ctx).Get("/items")
		if !errors.Is(err, context.DeadlineExceeded) || time.Since(start) != 30*time.Millisecond {
			t.Fatalf("换节点后仍应受原截止时间约束: elapsed=%v err=%v", time.Since(start), err)
		}
		if strings.Join(hosts, ",") != "example.test,backup.test" {
			t.Fatalf("请求应切换到备用节点: %v", hosts)
		}
	})
}

func TestDefaultSummaryResponseBodyTimeout(t *testing.T) {
	check := func(t *testing.T, target string, want error, configure func(*resty.Client)) {
		t.Helper()
		buf := captureLogs(t)
		client := newTestClient(t, "download", httpcall.OptResty(configure))
		defer client.Close()
		_, err := client.Request(t.Context()).Get(target)
		if !errors.Is(err, want) {
			t.Fatalf("读取响应体错误 = %v，期望 %v", err, want)
		}
		logs := records(t, buf)
		if len(logs) != 1 || logs[0]["level"] != "ERROR" {
			t.Fatalf("读取超时应只记录一条错误日志: %v", logs)
		}
		details := downstreamDetails(t, logs[0])
		if details["status"] != float64(http.StatusOK) || details["err"] != "request timed out" {
			t.Fatalf("读取超时应保留已收到的状态码并记录超时摘要: %v", details)
		}
	}

	t.Run("客户端超时", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
			w.(http.Flusher).Flush()
			<-r.Context().Done()
		}))
		defer server.Close()
		check(t, server.URL, context.DeadlineExceeded, func(r *resty.Client) {
			r.SetTimeout(200 * time.Millisecond)
		})
	})
	t.Run("连接读取超时", func(t *testing.T) {
		check(t, "https://example.test/download", os.ErrDeadlineExceeded, func(r *resty.Client) {
			r.SetTransport(roundTripFunc(func(req *http.Request) (*http.Response, error) {
				resp := response(req, http.StatusOK)
				err := &net.OpError{
					Op:  "read",
					Net: "tcp",
					Err: os.ErrDeadlineExceeded,
				}
				resp.Body = io.NopCloser(iotest.ErrReader(err))
				return resp, nil
			}))
		})
	})
}

func TestDefaultSummaryOmitsSignedURL(t *testing.T) {
	const marker = "synthetic-signature-9248"
	const signed = "https://user:" + marker + "@example.test/a%2Fb?signature=" + marker + "#" + marker
	for _, tc := range []struct {
		name    string
		target  string
		failure error
		wantURL string
	}{
		{name: "成功", target: signed, wantURL: "https://example.test/a%2Fb"},
		{name: "传输失败", target: signed, failure: errors.New("download failed for " + signed), wantURL: "https://example.test/a%2Fb"},
		{name: "非法地址", target: "https://example.test/%zz?signature=" + marker},
	} {
		t.Run(tc.name, func(t *testing.T) {
			buf := captureLogs(t)
			client := newTestClient(t, "download", httpcall.OptResty(func(r *resty.Client) {
				r.SetTransport(roundTripFunc(func(req *http.Request) (*http.Response, error) {
					if tc.failure != nil {
						return nil, tc.failure
					}
					return response(req, http.StatusOK), nil
				}))
			}))
			_, err := client.Request(context.Background()).Get(tc.target)
			if (err != nil) != (tc.failure != nil || tc.wantURL == "") {
				t.Fatalf("非预期请求结果: %v", err)
			}
			logs := records(t, buf)
			if len(logs) != 1 || strings.Contains(buf.String(), marker) {
				t.Fatalf("摘要应恰好一条且无签名: %s", buf)
			}
			details := downstreamDetails(t, logs[0])
			if details["url"] != tc.wantURL || (err != nil && details["err"] == "") {
				t.Fatalf("摘要缺少目标或错误说明: %v", details)
			}
		})
	}
}

func TestConfiguredHost(t *testing.T) {
	for name, target := range map[string]httpcall.Option{
		"baseURL": httpcall.OptBaseURL("https://example.test"),
		"cluster": twoNodeCluster(),
	} {
		for _, tc := range []struct {
			name, clientHost string
			requestHost      *string
			allowed          bool
		}{
			{"request", "", new("example.test:8080"), false},
			{"client", "other.test", nil, false},
			{"same", "", new("EXAMPLE.TEST"), true},
			{"request wins", "other.test", new("example.test"), true},
			{"empty fallback", "other.test", new(""), false},
		} {
			t.Run(name+"/"+tc.name, func(t *testing.T) {
				var hooks, sent int
				client := newTestClient(t, "host", target, httpcall.OptLogRequests(false), httpcall.OptResty(func(r *resty.Client) {
					if tc.clientHost != "" {
						r.SetHeader("Host", tc.clientHost)
					}
					r.SetPreRequestHook(func(_ *resty.Client, _ *http.Request) error {
						hooks++
						return nil
					})
					r.SetTransport(roundTripFunc(func(req *http.Request) (*http.Response, error) {
						sent++
						return response(req, http.StatusOK), nil
					}))
				}))
				defer client.Close()
				req := client.Request(t.Context())
				if tc.requestHost != nil {
					req.SetHeader("Host", *tc.requestHost)
				}
				_, err := req.Get("/items")
				if tc.allowed {
					if err != nil || hooks != 1 || sent != 1 {
						t.Fatalf("matching host: hooks=%d sent=%d err=%v", hooks, sent, err)
					}
				} else if err == nil || !strings.Contains(err.Error(), "overriding the request host") || hooks != 0 || sent != 0 || req.Attempt != 1 {
					t.Fatalf("host override: attempts=%d hooks=%d sent=%d err=%v", req.Attempt, hooks, sent, err)
				}
			})
		}
	}
}

func TestAbsoluteURLCustomHost(t *testing.T) {
	var host string
	client := newTestClient(t, "absolute", httpcall.OptResty(func(r *resty.Client) {
		r.SetTransport(roundTripFunc(func(req *http.Request) (*http.Response, error) {
			host = req.Host
			return response(req, http.StatusOK), nil
		}))
	}))
	defer client.Close()
	_, err := client.Request(t.Context()).SetHeader("Host", "virtual.test").Get("https://example.test/items")
	if err != nil || host != "virtual.test" {
		t.Fatalf("host=%q err=%v", host, err)
	}
}

func TestClusterRetryChecksHostAgainstNewNode(t *testing.T) {
	var sent []string
	client := newTestClient(t, "retry-host", twoNodeCluster(), httpcall.OptResty(func(r *resty.Client) {
		r.SetTransport(roundTripFunc(func(req *http.Request) (*http.Response, error) {
			sent = append(sent, req.URL.Host)
			return response(req, http.StatusServiceUnavailable), nil
		}))
	}))
	defer client.Close()
	_, err := client.Request(t.Context()).SetHeader("Host", "example.test").Get("/items")
	if err == nil || !strings.Contains(err.Error(), "overriding the request host") || len(sent) != 1 || sent[0] != "example.test" {
		t.Fatalf("retry must reject the previous node's Host: sent=%v err=%v", sent, err)
	}
}
