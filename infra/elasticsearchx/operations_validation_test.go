package elasticsearchx

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/bpcoder16/pixiu/logit"
)

func TestSearchRejectsNonArrayHits(t *testing.T) {
	for _, hits := range []string{"null", "{}", "123", `"hits"`, "true"} {
		for _, partial := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/partial=%t", hits, partial), func(t *testing.T) {
				body := &errorResponseBody{Reader: strings.NewReader(fmt.Sprintf(`{"timed_out":%t,"hits":{"hits":%s}}`, partial, hits))}
				c := newLoggingTestClient(t, func(req *http.Request) (*http.Response, error) {
					return &http.Response{StatusCode: 200, Body: body}, nil
				})
				result, err := c.Search(context.Background(), "products", map[string]any{})
				var partialErr *PartialSearchError
				if err == nil || errors.As(err, &partialErr) || result.Hits != nil || result.TimedOut || body.closed != 1 {
					t.Fatalf("无效命中数组未被拒绝或未收尾: result=%+v err=%v closed=%d", result, err, body.closed)
				}
			})
		}
	}
}

func TestGetValidatesResponseShape(t *testing.T) {
	for _, tt := range []struct {
		name     string
		response string
		want     string
		wantErr  bool
	}{
		{
			name:     "空对象",
			response: `{}`,
			wantErr:  true,
		},
		{
			name:     "null响应",
			response: `null`,
			wantErr:  true,
		},
		{
			name:     "缺少found",
			response: `{"_source":{}}`,
			wantErr:  true,
		},
		{
			name:     "null标记",
			response: `{"found":null}`,
			wantErr:  true,
		},
		{
			name:     "成功状态下未找到",
			response: `{"found":false}`,
			wantErr:  true,
		},
		{
			name:     "数字source",
			response: `{"found":true,"_source":123}`,
			wantErr:  true,
		},
		{
			name:     "数组source",
			response: `{"found":true,"_source":[]}`,
			wantErr:  true,
		},
		{
			name:     "null source",
			response: `{"found":true,"_source":null}`,
			wantErr:  true,
		},
		{
			name:     "禁用source",
			response: `{"found":true}`,
		},
		{
			name:     "空文档",
			response: `{"found":true,"_source":{}}`,
			want:     `{}`,
		},
		{
			name:     "精度与空白",
			response: "{\"found\":true,\"_source\": \n {\"id\":9007199254740993}}",
			want:     `{"id":9007199254740993}`,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			body := &errorResponseBody{Reader: strings.NewReader(tt.response)}
			c := newLoggingTestClient(t, func(req *http.Request) (*http.Response, error) {
				return &http.Response{StatusCode: 200, Body: body}, nil
			})
			result, err := c.Get(context.Background(), "products", "1")
			if (err != nil) != tt.wantErr || errors.Is(err, ErrNotFound) || string(result) != tt.want || body.closed != 1 {
				t.Fatalf("Get 响应校验错误: result=%s err=%v closed=%d", result, err, body.closed)
			}
			if tt.name == "禁用source" && result != nil {
				t.Fatal("禁用 source 应返回 nil")
			}
		})
	}
}

func TestIndexValidatesResponseShape(t *testing.T) {
	for _, tt := range []struct {
		name     string
		response string
		wantErr  bool
	}{
		{
			name:    "空响应",
			wantErr: true,
		},
		{
			name:     "空对象",
			response: `{}`,
			wantErr:  true,
		},
		{
			name:     "null响应",
			response: `null`,
			wantErr:  true,
		},
		{
			name:     "截断",
			response: `{"result":`,
			wantErr:  true,
		},
		{
			name:     "缺少分片",
			response: `{"result":"created"}`,
			wantErr:  true,
		},
		{
			name:     "缺少结果",
			response: `{"_shards":{"total":1,"successful":1,"failed":0}}`,
			wantErr:  true,
		},
		{
			name:     "缺少失败数",
			response: `{"result":"created","_shards":{"total":1,"successful":1}}`,
			wantErr:  true,
		},
		{
			name:     "null失败数",
			response: `{"result":"created","_shards":{"total":1,"successful":1,"failed":null}}`,
			wantErr:  true,
		},
		{
			name:     "负计数",
			response: `{"result":"created","_shards":{"total":1,"successful":1,"failed":-1}}`,
			wantErr:  true,
		},
		{
			name:     "矛盾计数",
			response: `{"result":"created","_shards":{"total":1,"successful":1,"failed":1}}`,
			wantErr:  true,
		},
		{
			name:     "拒绝额外JSON",
			response: `{"result":"created","_shards":{"total":1,"successful":1,"failed":0}} {}`,
			wantErr:  true,
		},
		{
			name:     "创建",
			response: `{"result":"created","_shards":{"total":1,"successful":1,"failed":0}}`,
		},
		{
			name:     "覆盖与未分配副本",
			response: `{"result":"updated","_shards":{"total":2,"successful":1,"failed":0}}`,
		},
		{
			name:     "pipeline丢弃",
			response: `{"result":"noop","_shards":{"total":0,"successful":0,"failed":0}}`,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			body := &errorResponseBody{Reader: strings.NewReader(tt.response)}
			c := newLoggingTestClient(t, func(req *http.Request) (*http.Response, error) {
				return &http.Response{StatusCode: 201, Body: body}, nil
			})
			err := c.Index(context.Background(), "products", "1", map[string]any{})
			if (err != nil) != tt.wantErr || body.closed != 1 {
				t.Fatalf("Index 响应校验错误: err=%v closed=%d", err, body.closed)
			}
		})
	}
}

func TestIndexReplicaFailuresDoNotFailWrite(t *testing.T) {
	for _, closeFails := range []bool{false, true} {
		t.Run(fmt.Sprint(closeFails), func(t *testing.T) {
			buf := captureElasticsearchLogs(t)
			var closeErr error
			if closeFails {
				closeErr = errors.New("close failed")
			}
			body := &errorResponseBody{
				Reader:   strings.NewReader(`{"result":"created","_shards":{"total":2,"successful":1,"failed":1,"failures":[{"reason":"secret"}]}}`),
				closeErr: closeErr,
			}
			c := newLoggingTestClient(t, func(req *http.Request) (*http.Response, error) {
				return &http.Response{StatusCode: 201, Body: body}, nil
			}, OptLogRequests(true))
			ctx := logit.WithStart(context.Background())
			err := c.Index(ctx, "products", "1", map[string]any{})
			if !errors.Is(err, closeErr) || body.closed != 1 {
				t.Fatalf("副本失败影响写入结果或关闭错误丢失: err=%v closed=%d", err, body.closed)
			}
			logit.InfoDuration(ctx, "done")
			records := readLogRecords(t, buf)
			wantLevel, wantErrorType := "WARN", ""
			if closeFails {
				wantLevel, wantErrorType = "ERROR", "response_error"
			}
			if len(records) != 2 || records[0]["level"] != wantLevel {
				t.Fatalf("副本失败日志级别或数量错误: %v", records)
			}
			details := records[0][logit.DownstreamDetailsKey].(map[string]any)
			if details["error_type"] != wantErrorType || details["failed_shards"] != float64(1) {
				t.Fatalf("副本失败日志详情错误: %v", records)
			}
			elapsed, ok := records[1]["elasticsearch_catalog_1_duration_ms"]
			if !ok || elapsed != records[0]["downstream_duration_ms"] || records[1]["elasticsearch_catalog_2_duration_ms"] != nil {
				t.Fatalf("分片失败耗时丢失或重复: %v", records)
			}
			if (err != nil && strings.Contains(err.Error(), "secret")) || strings.Contains(buf.String(), "secret") {
				t.Fatal("分片失败泄露服务端原因")
			}
		})
	}
}

func TestDeleteAndUpdateResults(t *testing.T) {
	const (
		okShards = `"_shards":{"total":2,"successful":1,"failed":0}`
		replica  = `"_shards":{"total":2,"successful":1,"failed":1}`
	)
	for _, tt := range []struct {
		name, operation string
		status          int
		response        string
		level, errType  string
	}{
		{"删除成功", "delete", 200, `{"result":"deleted",` + okShards + `}`, "INFO", ""},
		{"已删除", "delete", 404, `{"result":"not_found",` + okShards + `}`, "INFO", ""},
		{"已删除但副本失败", "delete", 404, `{"result":"not_found",` + replica + `}`, "WARN", ""},
		{"删除结果与状态矛盾", "delete", 200, `{"result":"not_found",` + okShards + `}`, "ERROR", "response_error"},
		{"删除缺少分片", "delete", 200, `{"result":"deleted"}`, "ERROR", "response_error"},
		{"删除索引缺失", "delete", 404, `{"error":{"type":"index_not_found_exception"}}`, "WARN", "index_not_found_exception"},
		{"更新成功", "update", 200, `{"result":"updated",` + okShards + `}`, "INFO", ""},
		{"更新无变化", "update", 200, `{"result":"noop","_shards":{"total":0,"successful":0,"failed":0}}`, "INFO", ""},
		{"更新副本失败", "update", 200, `{"result":"updated",` + replica + `}`, "WARN", ""},
		{"更新不应新增", "update", 200, `{"result":"created",` + okShards + `}`, "ERROR", "response_error"},
		{"更新分片矛盾", "update", 200, `{"result":"updated","_shards":{"total":1,"successful":1,"failed":1}}`, "ERROR", "response_error"},
		{"更新文档缺失", "update", 404, `{"error":{"type":"document_missing_exception"}}`, "WARN", "document_missing_exception"},
		{"更新冲突", "update", 409, `{"error":{"type":"version_conflict_engine_exception"}}`, "WARN", "version_conflict_engine_exception"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			buf := captureElasticsearchLogs(t)
			c := newLoggingTestClient(t, func(req *http.Request) (*http.Response, error) {
				return jsonResponse(req, tt.status, tt.response), nil
			}, OptLogRequests(true), OptLogDetails(true))
			ctx := logit.WithStart(context.Background())
			var err error
			var wantBody string
			if tt.operation == "delete" {
				err = c.Delete(ctx, "products-write", "1")
			} else {
				err = c.Update(ctx, "products-write", "1", map[string]int{"stock": 0})
				wantBody = `{"doc":{"stock":0}}`
			}
			if (err != nil) != (tt.errType != "") {
				t.Fatalf("写入结果错误: %v", err)
			}
			if tt.status >= 400 && tt.errType != "" {
				var httpErr *HTTPError
				if !errors.As(err, &httpErr) || httpErr.Status != tt.status || httpErr.Type != tt.errType {
					t.Fatalf("HTTP 错误丢失: %v", err)
				}
			}
			logit.InfoDuration(ctx, "done")
			records := readLogRecords(t, buf)
			if len(records) != 2 || records[0]["level"] != tt.level || records[1]["elasticsearch_catalog_1_duration_ms"] == nil || records[1]["elasticsearch_catalog_2_duration_ms"] != nil {
				t.Fatalf("日志分级、次数或耗时错误: %v", records)
			}
			details := records[0][logit.DownstreamDetailsKey].(map[string]any)
			if details["operation"] != tt.operation || details["status"] != float64(tt.status) || details["error_type"] != tt.errType || details["request_body"] != wantBody {
				t.Fatalf("写入日志详情错误: %v", details)
			}
			if tt.level == "WARN" && err == nil && details["failed_shards"] != float64(1) {
				t.Fatalf("副本失败数丢失: %v", details)
			}
		})
	}
}

func TestDeleteRejectsUnconfirmed404(t *testing.T) {
	const missing = `{"result":"not_found","_shards":{"total":1,"successful":1,"failed":0}}`
	for _, tt := range []struct {
		name, body string
	}{
		{"空响应", ""},
		{"网关响应", "<html>404</html>"},
		{"Get 文档缺失", `{"found":false}`},
		{"结果错误", `{"result":"deleted","_shards":{"total":1,"successful":1,"failed":0}}`},
		{"缺少分片", `{"result":"not_found"}`},
		{"分片矛盾", `{"result":"not_found","_shards":{"total":1,"successful":1,"failed":1}}`},
		{"同时携带错误", `{"error":{"type":"index_not_found_exception"},"result":"not_found","_shards":{"total":1,"successful":1,"failed":0}}`},
		{"尾部垃圾", missing + " trailing"},
		{"超限", missing + strings.Repeat(" ", 64<<10)},
	} {
		t.Run(tt.name, func(t *testing.T) {
			c := newLoggingTestClient(t, func(req *http.Request) (*http.Response, error) {
				return jsonResponse(req, http.StatusNotFound, tt.body), nil
			})
			err := c.Delete(context.Background(), "products", "1")
			var httpErr *HTTPError
			if !errors.As(err, &httpErr) || httpErr.Status != 404 || errors.Is(err, ErrNotFound) {
				t.Fatalf("未确认的 404 应保留 HTTP 错误: %v", err)
			}
		})
	}
}

func TestDeleteNotFoundPreservesBodyErrors(t *testing.T) {
	closeErr := errors.New("close failed")
	for _, readErr := range []error{nil, errors.New("read failed")} {
		t.Run(fmt.Sprint(readErr), func(t *testing.T) {
			buf := captureElasticsearchLogs(t)
			body := &errorResponseBody{
				Reader: &finalReadErrorBody{
					data: `{"result":"not_found","_shards":{"total":2,"successful":1,"failed":1}}`,
					err:  readErr,
				},
				closeErr: closeErr,
			}
			c := newLoggingTestClient(t, func(req *http.Request) (*http.Response, error) {
				return &http.Response{StatusCode: 404, Body: body}, nil
			}, OptLogRequests(true))
			err := c.Delete(context.Background(), "products", "1")
			var httpErr *HTTPError
			if !errors.Is(err, closeErr) || body.closed != 1 || errors.As(err, &httpErr) != (readErr != nil) || (readErr != nil && !errors.Is(err, readErr)) {
				t.Fatalf("读取或关闭错误丢失，或误判删除结果: %v", err)
			}
			records := readLogRecords(t, buf)
			if len(records) != 1 || records[0]["level"] != "ERROR" {
				t.Fatalf("错误日志数量或级别错误: %v", records)
			}
			details := records[0][logit.DownstreamDetailsKey].(map[string]any)
			if (details["failed_shards"] != nil) != (readErr == nil) {
				t.Fatalf("仅完整读取时应保留副本异常: %v", details)
			}
		})
	}
}
