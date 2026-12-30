package ossx

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"strings"
	"testing"
	"time"

	"github.com/aliyun/alibabacloud-oss-go-sdk-v2/oss"
	"github.com/bpcoder16/pixiu/logit"
)

type pausedUpload struct {
	started chan struct{}
	resume  chan struct{}
	done    chan struct{}
}

func (r *pausedUpload) Read(p []byte) (int, error) {
	close(r.started)
	<-r.resume
	close(r.done)
	return copy(p, "last chunk"), io.EOF
}

func TestEarlyUploadResponse(t *testing.T) {
	for _, status := range []int{http.StatusOK, http.StatusForbidden} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			body := &pausedUpload{
				started: make(chan struct{}),
				resume:  make(chan struct{}),
				done:    make(chan struct{}),
			}
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				// 收到第一段后提前响应，第二段仍在读取。显式关闭连接以免服务端先排空正文。
				<-body.started
				w.Header().Set("Connection", "close")
				w.Header().Set("x-oss-request-id", "early-id")
				w.WriteHeader(status)
				if status == http.StatusForbidden {
					_, _ = io.WriteString(w, "<Error><Code>AccessDenied</Code></Error>")
				}
				w.(http.Flusher).Flush()
				time.AfterFunc(100*time.Millisecond, func() { close(body.resume) })
			}))
			defer s.Close()
			buf := captureLogs(t)
			client := newTestClient(t, testConfig(s.URL), OptLogRequests(true))
			_, err := client.PutObject(t.Context(), PutObjectRequest{
				Key:  "upload.txt",
				Body: io.MultiReader(strings.NewReader("first chunk"), body),
			})
			select {
			case <-body.done:
			default:
				t.Error("PutObject 返回后仍在读取调用方的 Reader")
			}
			if status == http.StatusForbidden {
				if serviceErr, ok := errors.AsType[*oss.ServiceError](err); !ok || serviceErr.Code != "AccessDenied" {
					t.Fatalf("提前拒绝上传时应保留服务错误: %v", err)
				}
			} else if _, ok := errors.AsType[*oss.ClientError](err); !ok {
				t.Fatalf("收到 200 但上传未写完应返回客户端错误: %v", err)
			}
			var record map[string]any
			if err := json.Unmarshal(buf.Bytes(), &record); err != nil {
				t.Fatal(err)
			}
			details := record[logit.DownstreamDetailsKey].(map[string]any)
			if details["status"] != float64(status) || details["request_id"] != "early-id" ||
				(status == http.StatusOK && record["level"] != "ERROR") {
				t.Errorf("上传提前响应的结果日志错误: %v", record)
			}
		})
	}
}

func TestNullJSONServiceError(t *testing.T) {
	for _, body := range []string{"null", `{"Error": null}`, `{"Error":{"Code":"AccessDenied"}}`} {
		for _, method := range []string{http.MethodHead, http.MethodDelete} {
			t.Run(method+"/"+body, func(t *testing.T) {
				s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					w.Header().Set("Content-Type", "application/json")
					w.Header().Set("x-oss-request-id", "error-id")
					if method == http.MethodHead {
						w.Header().Set("x-oss-err", base64.StdEncoding.EncodeToString([]byte(body)))
					}
					w.WriteHeader(http.StatusForbidden)
					if method == http.MethodDelete {
						_, _ = io.WriteString(w, body)
					}
				}))
				defer s.Close()
				c := newTestClient(t, testConfig(s.URL))
				var err error
				if method == http.MethodHead {
					_, err = c.HeadObject(t.Context(), "file")
				} else {
					err = c.DeleteObject(t.Context(), "file")
				}
				want := "BadErrorResponse"
				if strings.Contains(body, "AccessDenied") {
					want = "AccessDenied"
				}
				se, ok := errors.AsType[*oss.ServiceError](err)
				if !ok || se == nil || se.Code != want || se.RequestID != "error-id" || se.StatusCode != 403 {
					t.Fatalf("服务错误应保留错误码、请求标识与状态: %v", err)
				}
			})
		}
	}
}

func TestTruncatedJSONServiceError(t *testing.T) {
	const partial = `{"Error":`
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Content-Length", "100")
		w.WriteHeader(http.StatusForbidden)
		_, _ = io.WriteString(w, partial)
	}))
	defer server.Close()
	c := newTestClient(t, testConfig(server.URL))
	err := c.DeleteObject(t.Context(), "file")
	se, ok := errors.AsType[*oss.ServiceError](err)
	if !ok || se.Code != "BadErrorResponse" || string(se.Snapshot) != partial || !strings.Contains(se.Message, io.ErrUnexpectedEOF.Error()) {
		t.Fatalf("SDK 应保留错误正文的已读内容和读取错误: %v", err)
	}
}

func TestCancelCause(t *testing.T) {
	ctx, cancel := context.WithCancelCause(t.Context())
	defer cancel(nil)
	cause := errors.New("stop upload")
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusForbidden)
		w.(http.Flusher).Flush()
		cancel(cause)
		<-r.Context().Done()
	}))
	defer s.Close()
	c := newTestClient(t, testConfig(s.URL))
	for range 2 {
		// 首次请求途中取消，第二次在调用之前已取消。
		err := c.DeleteObject(ctx, "file")
		if !errors.Is(err, context.Canceled) || !errors.Is(err, cause) {
			t.Errorf("取消时应同时保留标准错误与自定义原因: %v", err)
		}
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (fn roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return fn(req)
}

func TestUploadDelayedWroteRequest(t *testing.T) {
	for _, tc := range []struct {
		name          string
		body          func() io.Reader
		contentLength int64
		retryBeforeOK bool
	}{
		{
			name:          "known-length",
			body:          func() io.Reader { return bytes.NewReader(bytes.Repeat([]byte("a"), 64*1024)) },
			contentLength: 64 * 1024,
		},
		{
			name: "chunked",
			body: func() io.Reader {
				return io.MultiReader(bytes.NewReader(bytes.Repeat([]byte("b"), 32*1024)))
			},
			contentLength: 0,
		},
		{
			name:          "empty",
			body:          func() io.Reader { return strings.NewReader("") },
			contentLength: 0,
		},
		{
			name:          "stale-conn-retry",
			body:          func() io.Reader { return bytes.NewReader(bytes.Repeat([]byte("c"), 16*1024)) },
			contentLength: 16 * 1024,
			retryBeforeOK: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			release := make(chan struct{})
			call := ossCall{
				client: &http.Client{
					Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
						trace := httptrace.ContextClientTrace(req.Context())
						if tc.retryBeforeOK {
							if trace != nil && trace.GotConn != nil {
								trace.GotConn(httptrace.GotConnInfo{Reused: true})
							}
							if trace != nil && trace.WroteRequest != nil {
								trace.WroteRequest(httptrace.WroteRequestInfo{Err: io.EOF})
							}
						}
						if trace != nil && trace.GotConn != nil {
							trace.GotConn(httptrace.GotConnInfo{})
						}
						if _, err := io.Copy(io.Discard, req.Body); err != nil {
							return nil, err
						}
						// 模拟响应先于写协程回调 WroteRequest 返回。
						go func() {
							<-release
							if trace != nil && trace.WroteRequest != nil {
								trace.WroteRequest(httptrace.WroteRequestInfo{})
							}
						}()
						time.AfterFunc(10*time.Millisecond, func() { close(release) })
						return &http.Response{
							StatusCode: http.StatusOK,
							Header:     http.Header{"X-Oss-Request-Id": []string{"ok-id"}},
							Body:       http.NoBody,
						}, nil
					}),
				},
				upload: &uploadBody{},
			}
			req, err := http.NewRequestWithContext(t.Context(), http.MethodPut, "https://example.test/object", io.NopCloser(tc.body()))
			if err != nil {
				t.Fatal(err)
			}
			req.ContentLength = tc.contentLength
			resp, err := call.Do(req)
			call.upload.stop()
			if err != nil {
				t.Fatalf("正常上传在 WroteRequest 稍晚到达时不应误判失败: %v", err)
			}
			_ = resp.Body.Close()
		})
	}

	t.Run("undrained-early-200", func(t *testing.T) {
		call := ossCall{
			client: &http.Client{
				Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
					// 只读了前缀便提前返回 200，不触发 WroteRequest，应立即拒绝而不等待。
					buf := make([]byte, 4)
					if _, err := req.Body.Read(buf); err != nil {
						return nil, err
					}
					return &http.Response{
						StatusCode: http.StatusOK,
						Header:     http.Header{"X-Oss-Request-Id": []string{"early-id"}},
						Body:       http.NoBody,
					}, nil
				}),
			},
			upload: &uploadBody{},
		}
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPut, "https://example.test/object", io.NopCloser(strings.NewReader("full-payload")))
		if err != nil {
			t.Fatal(err)
		}
		req.ContentLength = int64(len("full-payload"))
		resp, err := call.Do(req)
		call.upload.stop()
		if resp != nil {
			_ = resp.Body.Close()
		}
		if clientErr, ok := errors.AsType[*oss.ClientError](err); !ok || clientErr.Code != "IncompleteUpload" {
			t.Fatalf("请求体未读完收到 200 应立即返回 IncompleteUpload: %v", err)
		}
	})
}

func TestUploadLargeChunkedAndEmpty(t *testing.T) {
	payload := bytes.Repeat([]byte("pixiu-oss-upload"), 4096) // 64 KiB
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("读取上传正文失败: %v", err)
			return
		}
		if r.URL.Path == "/dict-bucket/empty.txt" {
			if len(got) != 0 {
				t.Errorf("空对象长度异常: %d", len(got))
			}
		} else if !bytes.Equal(got, payload) {
			t.Errorf("上传内容长度不符: got=%d want=%d", len(got), len(payload))
		}
		w.Header().Set("x-oss-request-id", "upload-id")
	}))
	defer s.Close()
	c := newTestClient(t, testConfig(s.URL))
	for range 8 {
		if _, err := c.PutObject(t.Context(), PutObjectRequest{
			Key:  "known.bin",
			Body: bytes.NewReader(payload),
		}); err != nil {
			t.Fatalf("已知长度 64 KiB 上传失败: %v", err)
		}
		if _, err := c.PutObject(t.Context(), PutObjectRequest{
			Key:  "chunked.bin",
			Body: io.MultiReader(bytes.NewReader(payload[:32*1024]), bytes.NewReader(payload[32*1024:])),
		}); err != nil {
			t.Fatalf("未知长度 chunked 64 KiB 上传失败: %v", err)
		}
		if _, err := c.PutObject(t.Context(), PutObjectRequest{
			Key:  "empty.txt",
			Body: strings.NewReader(""),
		}); err != nil {
			t.Fatalf("空对象上传失败: %v", err)
		}
	}
}
