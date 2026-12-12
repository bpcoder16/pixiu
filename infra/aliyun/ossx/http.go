package ossx

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"

	"github.com/aliyun/alibabacloud-oss-go-sdk-v2/oss"
)

// 每次调用单独保存响应信息，复用实例的 HTTP 客户端和连接池。
type objectHTTPClient struct {
	client         *http.Client
	status         int
	requestID      string
	rejectedUpload *uploadBody
}

func (c *objectHTTPClient) configure(opts *oss.Options) {
	opts.HttpClient = c
}

func (c *objectHTTPClient) Do(req *http.Request) (*http.Response, error) {
	var upload *uploadBody
	if req.Method == http.MethodPut {
		req, upload = prepareUpload(req)
	}
	resp, err := c.client.Do(req)
	if resp != nil {
		c.status = resp.StatusCode
		c.requestID = resp.Header.Get("X-Oss-Request-Id")
	}
	success := err == nil && c.status/100 == 2
	if upload != nil {
		if err == nil && !success {
			// HTTP/1 写入失败会关闭连接。等 SDK 读完错误正文再停止上传，避免丢失服务错误码。
			c.rejectedUpload = upload
		} else if writeErr := upload.finish(req.Context(), success); success && writeErr != nil {
			_ = resp.Body.Close()
			return nil, writeErr
		}
	}
	if err == nil && !success && strings.EqualFold(resp.Header.Get("Content-Type"), "application/json") {
		if err := c.checkJSONError(resp); err != nil {
			return nil, err
		}
	}
	return resp, err
}

// SDK v1.6.2 在自定义响应钩子之前解析错误。JSON 顶层或 Error 为 null
// 时会把 *ServiceError 置空后解引用。仅预检 JSON 错误，正常响应仍由 SDK 解析。
func (c *objectHTTPClient) checkJSONError(resp *http.Response) error {
	body, readErr := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	payload := body
	// HEAD 等没有正文的错误可能通过 X-Oss-Err 传递同一份 JSON。
	if readErr == nil && len(body) == 0 {
		if encoded := resp.Header.Get("X-Oss-Err"); encoded != "" {
			payload, readErr = base64.StdEncoding.DecodeString(encoded)
		}
	}
	if readErr == nil && !nullJSONError(payload) {
		resp.Body = io.NopCloser(bytes.NewReader(body))
		return nil
	}
	return errors.Join(&oss.ServiceError{
		StatusCode: c.status,
		RequestID:  c.requestID,
		Code:       "BadErrorResponse",
		Message:    "invalid OSS JSON error response",
		Headers:    resp.Header,
		Snapshot:   payload,
	}, readErr)
}

func nullJSONError(payload []byte) bool {
	if !bytes.Contains(payload, []byte("null")) {
		return false
	}
	// SDK 先精确判断 Error 键，再按结构体解析，后者不区分大小写且取最后一个匹配值。
	var fields map[string]json.RawMessage
	if json.Unmarshal(payload, &fields) != nil {
		return false
	}
	if fields == nil {
		return true
	}
	if fields["Error"] == nil {
		return false
	}
	var envelope struct {
		Error json.RawMessage
	}
	return json.Unmarshal(payload, &envelope) == nil && bytes.Equal(envelope.Error, []byte("null"))
}
