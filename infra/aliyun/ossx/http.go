package ossx

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptrace"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/aliyun/alibabacloud-oss-go-sdk-v2/oss"
)

// ossCall 只保存单次调用的状态。请求已由 SDK 签名，连接池仍由实例复用。
type ossCall struct {
	client    *http.Client
	status    int
	requestID string
	upload    *uploadBody
}

func (c *ossCall) options(opts *oss.Options) {
	opts.HttpClient = c
}

func (c *ossCall) Do(req *http.Request) (*http.Response, error) {
	if body := c.upload; body != nil {
		// SDK 已计算 ContentLength 并包装了 CRC64。保护最外层 Read 才能覆盖校验值更新。
		body.ReadCloser = req.Body
		body.expected = req.ContentLength
		body.writeDone = make(chan struct{})
		req.Body = body
		trace := &httptrace.ClientTrace{
			GotConn: func(httptrace.GotConnInfo) {
				body.resetWrite()
			},
			WroteRequest: func(info httptrace.WroteRequestInfo) {
				body.finishWrite(info.Err == nil)
			},
		}
		req = req.WithContext(httptrace.WithClientTrace(req.Context(), trace))
	}
	resp, err := c.client.Do(req)
	if err != nil {
		return nil, err
	}
	// 在 SDK 校验 CRC64 和解析响应前保留结果日志所需的元数据。
	c.status = resp.StatusCode
	c.requestID = resp.Header.Get(oss.HeaderOssRequestID)
	if c.status/100 != 2 {
		if strings.EqualFold(resp.Header.Get("Content-Type"), "application/json") {
			guardJSONError(resp)
		}
	} else if c.upload != nil && !c.upload.completed(req.Context()) {
		// 提前成功不能进入 SDK 的 CRC64 比对，此时写入协程可能仍在更新校验值。
		_ = resp.Body.Close()
		return nil, &oss.ClientError{
			Code:    "IncompleteUpload",
			Message: "received success before completing upload",
		}
	}
	return resp, nil
}

type uploadBody struct {
	io.ReadCloser
	expected  int64
	read      int64
	drained   atomic.Bool
	written   atomic.Bool
	writeMu   sync.Mutex
	writeDone chan struct{}
	mu        sync.Mutex
	stopped   bool
}

func (b *uploadBody) Read(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.stopped {
		return 0, io.ErrClosedPipe
	}
	n, err := b.ReadCloser.Read(p)
	b.read += int64(n)
	// 已知长度读满或未知长度读到 EOF 后，后续只剩 Transport 收尾并回调 WroteRequest。
	if (b.expected > 0 && b.read >= b.expected && (err == nil || err == io.EOF)) ||
		(b.expected <= 0 && err == io.EOF) {
		b.drained.Store(true)
	}
	return n, err
}

func (b *uploadBody) resetWrite() {
	b.writeMu.Lock()
	if b.writeDone == nil {
		b.writeDone = make(chan struct{})
	}
	b.writeMu.Unlock()
}

func (b *uploadBody) finishWrite(ok bool) {
	b.written.Store(ok)
	b.writeMu.Lock()
	done := b.writeDone
	b.writeDone = nil
	b.writeMu.Unlock()
	if done != nil {
		close(done)
	}
}

func (b *uploadBody) completed(ctx context.Context) bool {
	if b.written.Load() {
		return true
	}
	// 正常上传收到 2xx 时可能只差写协程收尾回调 WroteRequest；
	// 仅在请求体已读完时等待该回调，避免服务端提前 2xx 时空等未完成的 Reader。
	if !b.drained.Load() {
		return false
	}
	b.writeMu.Lock()
	done := b.writeDone
	b.writeMu.Unlock()
	if done == nil {
		return b.written.Load()
	}
	select {
	case <-done:
		return b.written.Load()
	case <-ctx.Done():
		return b.written.Load()
	}
}

// Transport 可能在 Do 返回后仍读取请求体。等在途读取结束并禁止后续读取，不关闭调用方的 Reader。
func (b *uploadBody) stop() {
	b.mu.Lock()
	b.stopped = true
	b.mu.Unlock()
}

// OSS SDK v1.6.2 会把 JSON null 解码成空的 *ServiceError 再解引用。
// 只在 SDK 的 JSON 错误分支检查，空错误交给 SDK 按无正文的 BadErrorResponse 处理。
func guardJSONError(resp *http.Response) {
	data, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if len(data) == 0 && resp.Header.Get(oss.HeaderOssERR) != "" {
		resp.Body = http.NoBody
		data, err = base64.StdEncoding.DecodeString(resp.Header.Get(oss.HeaderOssERR))
		if err != nil {
			return
		}
	} else if err != nil {
		// 让 SDK 保留已读部分和实际读取错误，不将中断误报为 JSON 格式错误。
		resp.Body = io.NopCloser(io.MultiReader(bytes.NewReader(data), readError{err}))
		return
	} else {
		resp.Body = io.NopCloser(bytes.NewReader(data))
	}
	if !bytes.Contains(data, []byte("null")) {
		return
	}
	var envelope struct {
		Error json.RawMessage
	}
	if bytes.Equal(bytes.TrimSpace(data), []byte("null")) ||
		(json.Unmarshal(data, &envelope) == nil && bytes.Equal(envelope.Error, []byte("null"))) {
		resp.Header.Del(oss.HeaderOssERR)
		resp.Body = http.NoBody
	}
}

type readError struct{ err error }

func (r readError) Read([]byte) (int, error) { return 0, r.err }
