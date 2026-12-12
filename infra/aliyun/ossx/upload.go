package ossx

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptrace"
	"sync"
	"sync/atomic"
)

// 每次上传单独保存响应信息，复用实例的 HTTP 客户端和连接池。
type uploadHTTPClient struct {
	client    *http.Client
	status    int
	requestID string
}

func (c *uploadHTTPClient) Do(req *http.Request) (*http.Response, error) {
	// SDK 已在请求体的 Read 内更新 CRC64，必须在这一层之外同步。
	body := &uploadBody{
		ReadCloser: req.Body,
		remaining:  req.ContentLength,
	}
	req.Body = body
	written := make(chan error, 1)
	trace := &httptrace.ClientTrace{
		WroteRequest: func(info httptrace.WroteRequestInfo) {
			// 回调可能晚于 Do 返回，不能阻塞传输协程。
			select {
			case written <- info.Err:
			default:
			}
		},
	}
	resp, err := c.client.Do(req.WithContext(httptrace.WithClientTrace(req.Context(), trace)))
	if resp != nil {
		c.status = resp.StatusCode
		c.requestID = resp.Header.Get("X-Oss-Request-Id")
	}
	// 非 2xx 仍交给 SDK 解析，保留原始服务错误及请求标识。
	success := err == nil && c.status/100 == 2
	if writeErr := body.finish(req.Context(), written, success); success && writeErr != nil {
		_ = resp.Body.Close()
		return nil, writeErr
	}
	return resp, err
}

type uploadBody struct {
	io.ReadCloser
	mu        sync.Mutex
	stopped   atomic.Bool
	remaining int64
	complete  bool
}

func (b *uploadBody) finish(ctx context.Context, written <-chan error, success bool) error {
	select {
	case err := <-written:
		return err
	default:
	}

	// 提前响应或取消时，Transport 仍可能在读。先禁止新读取并等在途 Read
	// 结束。不能等请求体 Close，HTTP/2 可能要先消费响应。
	b.stopped.Store(true)
	b.mu.Lock()
	complete := b.complete
	b.mu.Unlock()
	if !success {
		return nil
	}
	if !complete {
		return errors.New("ossx: received success response before upload completed")
	}
	// 数据已交给 Transport，但它可能仍在检查 EOF 或写最后一批数据。
	select {
	case err := <-written:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (b *uploadBody) Read(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.stopped.Load() {
		if b.complete {
			return 0, io.EOF
		}
		return 0, io.ErrClosedPipe
	}
	n, err := b.ReadCloser.Read(p)
	// 响应之后才读出的数据不能作为上传完成的依据。
	if !b.stopped.Load() {
		if b.remaining > 0 {
			b.remaining -= int64(n)
			b.complete = b.remaining == 0
		} else {
			b.complete = err == io.EOF
		}
	}
	return n, err
}
