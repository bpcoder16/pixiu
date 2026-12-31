package elasticsearchx

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/bpcoder16/pixiu/logit"
)

// operation 只在一次同步操作内使用，元数据直接交给日志，不存入 context。
type operation struct {
	name         string
	index        string
	errorType    string
	bulk         *BulkResult
	failedShards *int // 写入操作在解析后填充，仅用于最终日志，不参与错误判定。
}

func (c *Client) jsonRequest(ctx context.Context, method, suffix string, op operation, payload any, decode func([]byte) error) error {
	body, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("elasticsearchx: encode %s request: %w", op.name, err)
	}
	return c.request(ctx, method, suffix, op, body, "application/json", decode)
}

// request 独占响应体；先完成解析与收尾，再按最终错误记录一次日志和耗时。
func (c *Client) request(ctx context.Context, method, suffix string, op operation, body []byte, contentType string, decode func([]byte) error) (resultErr error) {
	if ctx == nil {
		return errors.New("elasticsearchx: nil context")
	}
	if c.closed.Load() {
		return errClientClosed
	}
	if strings.TrimSpace(op.index) == "" || strings.Contains(op.index, "/") {
		return errors.New("elasticsearchx: invalid index")
	}
	path := "/" + url.PathEscape(op.index)
	if suffix != "" {
		path += "/" + suffix
	}
	var requestBody io.Reader
	if len(body) > 0 {
		requestBody = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, path, requestBody)
	if err != nil {
		return fmt.Errorf("elasticsearchx: build %s request: %w", op.name, err)
	}
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	started := time.Now()
	var res *http.Response
	var responseBody []byte
	// 仅在最终返回错误时作为兜底分类，具体错误类型由后续流程覆盖。
	op.errorType = "response_error"
	defer func() {
		duration := time.Since(started)
		logit.AddDownstreamDurationAuto(ctx, c.durationPrefix, duration)
		c.logResult(req, op, res, resultErr, duration, body, responseBody)
	}()
	res, err = c.perform(req)
	if err != nil {
		op.errorType = "transport_error"
		return fmt.Errorf("elasticsearchx: %s request: %w", op.name, err)
	}
	defer func() {
		if err := res.Body.Close(); err != nil {
			resultErr = errors.Join(resultErr, fmt.Errorf("elasticsearchx: close %s response: %w", op.name, err))
		}
	}()
	httpFailed := res.StatusCode < 200 || res.StatusCode >= 300
	if httpFailed {
		responseBody, err = readLimitedResponse(res.Body)
	} else {
		responseBody, err = readResponse(res)
	}
	// 即使已读到完整 JSON，读取失败时也不能确认写入、文档缺失或部分结果。
	if err != nil {
		err = fmt.Errorf("elasticsearchx: read %s response: %w", op.name, err)
		if httpFailed {
			return errors.Join(&HTTPError{Status: res.StatusCode}, err)
		}
		return err
	}
	if httpFailed {
		return op.decodeHTTPError(responseBody, res.StatusCode)
	}
	return decode(responseBody)
}

// ContentLength 只用于预分配，仍读到 EOF。为 ReadFrom 最后一次读取预留空间，避免额外扩容。
func readResponse(res *http.Response) ([]byte, error) {
	if res.ContentLength <= 0 || res.ContentLength > 4<<20 {
		return io.ReadAll(res.Body)
	}
	var buf bytes.Buffer
	buf.Grow(int(res.ContentLength) + bytes.MinRead)
	_, err := buf.ReadFrom(res.Body)
	return buf.Bytes(), err
}

// 验活与 HTTP 错误体只多读一个字节判定超限，详情日志至多保留前 64 KiB。
func readLimitedResponse(body io.Reader) ([]byte, error) {
	const limit = 64 << 10
	data, err := io.ReadAll(io.LimitReader(body, limit+1))
	if len(data) > limit {
		return data[:limit], errors.Join(errors.New("response exceeds 64 KiB"), err)
	}
	return data, err
}

func (op operation) decodeHTTPError(data []byte, status int) error {
	if len(data) == 0 {
		return &HTTPError{Status: status}
	}
	type serverError struct {
		ErrorCause
		RootCause []ErrorCause `json:"root_cause"`
	}
	var cause serverError
	var err error
	if op.name == "delete" && status == http.StatusNotFound {
		// Delete 的文档缺失是写入结果，不能依据 Get 的 found 标记或仅凭 404 判定。
		var payload struct {
			writeResponse
			Error *serverError `json:"error"`
		}
		err = json.Unmarshal(data, &payload)
		if payload.Error != nil {
			cause = *payload.Error
		} else if err == nil && payload.Result == "not_found" {
			err = op.checkWriteShards(payload.writeResponse)
			if err == nil {
				return nil
			}
		}
	} else {
		var payload struct {
			Found *bool       `json:"found"`
			Error serverError `json:"error"`
		}
		err = json.Unmarshal(data, &payload)
		cause = payload.Error
		if err == nil && op.name == "get" && status == http.StatusNotFound && payload.Found != nil && !*payload.Found && cause.Type == "" {
			return ErrNotFound
		}
	}
	httpErr := &HTTPError{
		Status:    status,
		Type:      cause.Type,
		Reason:    cause.Reason,
		RootCause: cause.RootCause,
		CausedBy:  cause.CausedBy,
	}
	if err != nil {
		return errors.Join(httpErr, fmt.Errorf("elasticsearchx: decode HTTP error response: %w", err))
	}
	return httpErr
}
