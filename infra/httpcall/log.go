package httpcall

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/bpcoder16/pixiu/logit"
	"github.com/go-resty/resty/v2"
)

const downstreamHTTPMessage = "HttpCall"

type startKey struct{}

// restyStderrLogger 保留 Resty 内部警告和错误，不输出调试日志。
type restyStderrLogger struct{ name string }

func (l restyStderrLogger) Errorf(format string, args ...any) { l.write("ERROR", format, args...) }
func (l restyStderrLogger) Warnf(format string, args ...any)  { l.write("WARN", format, args...) }
func (restyStderrLogger) Debugf(string, ...any)               {}

func (l restyStderrLogger) write(level, format string, args ...any) {
	message := fmt.Sprintf(format, args...)
	// 一次写入一条物理行，便于并发请求的 stderr 收集器分辨记录。
	record := fmt.Appendf(nil, "httpcall: name=%q level=%s message=%q\n", l.name, level, message)
	_, _ = os.Stderr.Write(record)
}

func (c *Client) onBeforeRequest(_ *resty.Client, req *resty.Request) error {
	// 首次发送覆盖父请求的计时和路由，重试沿用，curl 预处理不计入。
	if req.Attempt != 1 {
		return nil
	}
	ctx := context.WithValue(req.Context(), startKey{}, time.Now())
	if c.cluster != nil && ctx.Value(routeKey{}) != nil {
		// 业务前置回调可能在选址前失败，此时不能记录父请求的节点。
		ctx = context.WithValue(ctx, routeKey{}, nil)
	}
	req.SetContext(ctx)
	// 只在首次发送时补充，跳过 curl 预处理并让重试沿用请求头；不修改共享客户端。
	if c.propagateLogID && !hasTraceHeader(req.Header) && !hasTraceHeader(c.resty.Header) {
		if id, ok := logit.LogIDFromContext(req.Context()); ok {
			req.SetHeader(TraceHeader, id)
		}
	}
	return nil
}

func hasTraceHeader(header http.Header) bool {
	for key := range header {
		if strings.EqualFold(key, TraceHeader) {
			return true
		}
	}
	return false
}

func (c *Client) logSuccess(_ *resty.Client, resp *resty.Response) {
	duration := c.recordDuration(resp.Request)
	if !c.logRequests {
		return
	}
	ctx := resp.Request.Context()
	level := logit.InfoLevel
	if resp.StatusCode() >= 400 {
		if !logit.WarnEnabled(ctx) {
			return
		}
		level = logit.WarnLevel
	} else if !logit.InfoEnabled(ctx) {
		return
	}
	c.log(resp.Request, level, resp, nil, duration)
}

func (c *Client) logError(req *resty.Request, err error) {
	duration := c.recordDuration(req)
	if !c.logRequests {
		return
	}
	if !logit.ErrorEnabled(req.Context()) {
		return
	}
	var resp *resty.Response
	if responseError, ok := errors.AsType[*resty.ResponseError](err); ok {
		resp = responseError.Response
	}
	c.log(req, logit.ErrorLevel, resp, err, duration)
}

// 结果日志被过滤时仍记录请求级耗时，供业务在结束时调用 InfoDuration 汇总。
func (c *Client) recordDuration(req *resty.Request) time.Duration {
	ctx := req.Context()
	duration := time.Duration(0)
	// 执行前被拒绝的请求尚未写入起点，不能读取从父请求继承的时间。
	if req.Attempt > 0 {
		if started, ok := ctx.Value(startKey{}).(time.Time); ok {
			duration = time.Since(started)
		}
	}
	logit.AddDownstreamDurationAuto(ctx, c.durationPrefix, duration)
	return duration
}

func (c *Client) log(req *resty.Request, level logit.Level, resp *resty.Response, err error, duration time.Duration) {
	ctx := req.Context()
	status := 0
	proto := ""
	if resp != nil {
		status = resp.StatusCode()
		proto = resp.Proto()
	}
	details := map[string]any{
		"method":         req.Method,
		"attempt":        req.Attempt,
		"url":            requestURL(req, c.logDetails),
		"status":         status,
		"response_proto": proto,
		"err":            resultError(err, c.logDetails),
	}
	if c.cluster != nil && req.Attempt > 0 {
		if state, ok := ctx.Value(routeKey{}).(*requestRoute); ok {
			if state.previous == nil {
				details["attempted_nodes"] = []string{state.current.base.Host}
			} else {
				details["attempted_nodes"] = []string{state.previous.base.Host, state.current.base.Host}
			}
		}
	}
	if c.logDetails {
		appendHTTPDetails(details, req, resp)
	}
	fields := logit.DownstreamFields(downstreamHTTPMessage, c.name, duration, details)
	// 跳过本方法和包级 Output 的栈帧，让 caller 指向 logSuccess/logError。
	logit.Output(ctx, level, 1, downstreamHTTPMessage, fields...)
}

func appendHTTPDetails(details map[string]any, req *resty.Request, resp *resty.Response) {
	requestHeaders := http.Header{}
	requestContentLength := int64(0)
	requestBody := ""
	// 无本轮响应时，RawRequest 可能仍属于上次重试或 curl 预处理。
	if resp != nil && req.RawRequest != nil {
		requestHeaders = req.RawRequest.Header.Clone()
		requestContentLength = req.RawRequest.ContentLength
		requestBody = requestBodyForLog(req)
	} else if req.Header != nil {
		requestHeaders = req.Header.Clone()
	}
	if requestHeaders == nil {
		requestHeaders = http.Header{}
	}

	responseHeaders := http.Header{}
	responseBody := ""
	finalURL := ""
	statusText := ""
	responseContentLength := int64(0)
	if resp != nil {
		responseHeaders = resp.Header().Clone()
		responseBody = string(resp.Body())
		statusText = resp.Status()
		if raw := resp.RawResponse; raw != nil {
			responseContentLength = raw.ContentLength
			if raw.Request != nil && raw.Request.URL != nil {
				finalURL = raw.Request.URL.String()
			}
		}
	}
	if responseHeaders == nil {
		responseHeaders = http.Header{}
	}

	details["request_headers"] = requestHeaders
	details["request_content_length"] = requestContentLength
	details["request_body"] = requestBody

	details["response_headers"] = responseHeaders
	details["response_body"] = responseBody
	details["response_content_length"] = responseContentLength
	details["response_status_text"] = statusText
	details["final_url"] = finalURL
}

// 只读取 Resty 准备的可重读副本，不能消耗业务请求流。
func requestBodyForLog(req *resty.Request) string {
	if req.RawRequest == nil || req.RawRequest.GetBody == nil {
		return ""
	}
	reader, err := req.RawRequest.GetBody()
	if err != nil {
		return ""
	}
	defer reader.Close()
	body, err := io.ReadAll(reader)
	if err != nil {
		return ""
	}
	return string(body)
}

// 优先使用实际构造的初始请求；仅显式开启详情时记录原始地址。
func requestURL(req *resty.Request, detailed bool) string {
	var target *url.URL
	if req.RawRequest != nil && req.RawRequest.URL != nil {
		target = req.RawRequest.URL
		if detailed {
			return target.String()
		}
	} else {
		if detailed {
			return req.URL
		}
		var err error
		target, err = url.Parse(req.URL)
		if err != nil {
			return ""
		}
	}
	if target.Opaque != "" {
		return ""
	}
	public := url.URL{
		Scheme:  target.Scheme,
		Host:    target.Host,
		Path:    target.Path,
		RawPath: target.RawPath,
	}
	return public.String()
}

// SDK、传输层及自定义回调均可能在错误链中回显签名，不在默认摘要中拼接错误原文。
func resultError(err error, detailed bool) string {
	switch {
	case err == nil:
		return ""
	case detailed:
		return err.Error()
	case errors.Is(err, context.Canceled):
		return "request canceled"
	case errors.Is(err, context.DeadlineExceeded):
		return "request timed out"
	}
	if urlErr, ok := errors.AsType[*url.Error](err); ok {
		if urlErr.Op == "parse" {
			return "invalid URL"
		}
		if urlErr.Timeout() {
			return "request timed out"
		}
		return "transport error"
	}
	// 读取响应体时，连接超时错误可能没有 *url.Error 包装。
	if networkErr, ok := errors.AsType[net.Error](err); ok && networkErr.Timeout() {
		return "request timed out"
	}
	return "request failed"
}
