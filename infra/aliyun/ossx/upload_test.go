package ossx

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/aliyun/alibabacloud-oss-go-sdk-v2/oss"
	"github.com/bpcoder16/pixiu/logit"
)

// HTTP/1 写完声明的长度后仍会再读一次，确认 Reader 没有多余数据。
type uploadWithDelayedEOF struct {
	*strings.Reader
	flushed chan struct{}
}

func (r *uploadWithDelayedEOF) Read(p []byte) (int, error) {
	if r.Len() == 0 {
		select {
		case <-r.flushed:
		case <-time.After(3 * time.Second):
			return 0, errors.New("未收到完整上传的响应")
		}
		time.Sleep(50 * time.Millisecond)
	}
	return r.Reader.Read(p)
}

func TestPutObjectResponseDuringEOFCheck(t *testing.T) {
	payload := strings.Repeat("data", 32*1024)
	flushed := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer close(flushed)
		n, err := io.Copy(io.Discard, r.Body)
		if err != nil || n != int64(len(payload)) {
			t.Errorf("服务端未收到完整请求体: %d, %v", n, err)
		}
		w.Header().Set("Connection", "close")
		w.Header().Set("X-Oss-Request-Id", "complete-id")
		w.WriteHeader(http.StatusOK)
		w.(http.Flusher).Flush()
	}))
	defer server.Close()
	client := newTestClient(t, testConfig(server.URL))
	result, err := client.PutObject(t.Context(), PutObjectRequest{
		Key: "complete.txt",
		Body: &uploadWithDelayedEOF{
			Reader:  strings.NewReader(payload),
			flushed: flushed,
		},
	})
	if err != nil || result.RequestID != "complete-id" {
		t.Fatalf("已写完 Content-Length 的上传应成功: %+v, %v", result, err)
	}
}

// 让最后一次 Read 与服务端提前响应重叠，覆盖同一次返回数据和 EOF 的合法 Reader。
type delayedUpload struct {
	started chan struct{}
	flushed chan struct{}
	done    chan struct{}
}

func (r *delayedUpload) Read(p []byte) (int, error) {
	select {
	case <-r.done:
		return 0, io.EOF
	default:
	}
	close(r.started)
	defer close(r.done)
	select {
	case <-r.flushed:
	case <-time.After(3 * time.Second):
		return 0, errors.New("未收到提前响应")
	}
	time.Sleep(50 * time.Millisecond)
	p[0] = 'x'
	return 1, io.EOF
}

func TestPutObjectEarlyResponse(t *testing.T) {
	for _, status := range []int{http.StatusForbidden, http.StatusRequestEntityTooLarge, http.StatusOK} {
		t.Run(strconv.Itoa(status), func(t *testing.T) {
			reader := &delayedUpload{
				started: make(chan struct{}),
				flushed: make(chan struct{}),
				done:    make(chan struct{}),
			}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				ctrl := http.NewResponseController(w)
				if err := ctrl.EnableFullDuplex(); err != nil {
					t.Error(err)
					return
				}
				select {
				case <-reader.started:
				case <-r.Context().Done():
					return
				}
				w.Header().Set("Connection", "close")
				w.Header().Set("X-Oss-Request-Id", "early-id")
				const denied = "<Error><Code>AccessDenied</Code><RequestId>early-id</RequestId></Error>"
				if status == http.StatusForbidden {
					w.Header().Set("Content-Length", strconv.Itoa(len(denied)))
				} else {
					w.Header().Set("Content-Length", "0")
				}
				w.WriteHeader(status)
				if err := ctrl.Flush(); err != nil {
					t.Error(err)
				}
				close(reader.flushed)
				if status == http.StatusForbidden {
					// 响应头先到，等客户端有机会发起下一次 Read 后再发错误正文。
					<-reader.done
					time.Sleep(30 * time.Millisecond)
					_, _ = io.WriteString(w, denied)
				}
			}))
			defer server.Close()
			logs := captureLogs(t)
			client := newTestClient(t, testConfig(server.URL), OptLogRequests(true))
			body := &borrowedReader{Reader: reader}
			if status == http.StatusForbidden {
				body.Reader = io.MultiReader(reader, strings.NewReader("more"))
			}
			_, err := client.PutObject(t.Context(), PutObjectRequest{
				Key:  "early.txt",
				Body: body,
			})
			select {
			case <-reader.done:
			default:
				t.Error("PutObject 返回后仍在读取调用方的 Reader")
			}
			if body.closed {
				t.Error("不得关闭借用的 Reader")
			}
			if status == http.StatusOK {
				if err == nil {
					t.Error("未发送完整请求体时不能把提前响应判为上传成功")
				}
			} else if serviceErr, ok := errors.AsType[*oss.ServiceError](err); !ok || serviceErr.StatusCode != status {
				t.Errorf("提前拒绝应保留服务错误: %v", err)
			} else if status == http.StatusForbidden && serviceErr.Code != "AccessDenied" {
				t.Errorf("未保留 OSS 错误正文中的错误码: %v", err)
			}
			var record map[string]any
			if err := json.Unmarshal(logs.Bytes(), &record); err != nil {
				t.Fatal(err)
			}
			details := record[logit.DownstreamDetailsKey].(map[string]any)
			if details["status"] != float64(status) || details["request_id"] != "early-id" {
				t.Errorf("提前响应的状态或请求标识丢失: %v", record)
			}
			if status == http.StatusOK && (record["level"] != "ERROR" || details["error_code"] != "client_error") {
				t.Errorf("提前成功响应应记录为客户端错误: %v", record)
			}
		})
	}
}
