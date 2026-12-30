package ossx

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"time"

	"github.com/aliyun/alibabacloud-oss-go-sdk-v2/oss"
	"github.com/bpcoder16/pixiu/infra/aliyun/internal/sdk"
	"github.com/bpcoder16/pixiu/logit"
)

const downstreamType = "AliyunOSS"

var ErrObjectNotFound = errors.New("ossx: object not found")

// PutObjectRequest 上传原始字节流；Body 由调用方关闭，调用完成前不得并发读写。
type PutObjectRequest struct {
	Key         string
	Body        io.Reader
	ContentType string
}

// PutFileRequest 上传本地文件；文件由本包打开并关闭。
type PutFileRequest struct {
	Key         string
	FilePath    string
	ContentType string
}

// PutObjectResult 保留服务端标识；ETag 不保证等于内容 MD5。
type PutObjectResult struct {
	RequestID string
	ETag      string
	VersionID string
}

// PutObject 以普通 PUT 上传流，保留 SDK 的 CRC64 校验，不自动重试。
// 超时或网络错误不证明远端未写入；调用方应自行决定覆盖、版本和重试策略。
func (c *Client) PutObject(ctx context.Context, req PutObjectRequest) (PutObjectResult, error) {
	if err := c.check(ctx); err != nil {
		return PutObjectResult{}, err
	}
	if req.Body == nil {
		return PutObjectResult{}, errors.New("ossx: body is required")
	}
	return c.put(ctx, "PutObject", req, nil)
}

// PutFile 流式上传文件，不把整个文件读入内存；文件收尾完成后才登记日志和耗时。
// 上传期间调用方不得并发修改或截断目标文件。
func (c *Client) PutFile(ctx context.Context, req PutFileRequest) (PutObjectResult, error) {
	if err := c.check(ctx); err != nil {
		return PutObjectResult{}, err
	}
	file, err := os.Open(req.FilePath)
	if err != nil {
		return PutObjectResult{}, fmt.Errorf("ossx: open file: %w", err)
	}
	return c.put(ctx, "PutFile", PutObjectRequest{
		Key:         req.Key,
		Body:        file,
		ContentType: req.ContentType,
	}, file)
}

func (c *Client) put(ctx context.Context, operation string, req PutObjectRequest, file *os.File) (result PutObjectResult, err error) {
	start := time.Now()
	callCtx, cancel := context.WithTimeout(ctx, c.requestTimeout)
	defer cancel()
	call := ossCall{
		client: c.httpClient,
		upload: &uploadBody{},
	}
	defer func() {
		// 非 2xx 时先让 SDK 读完错误正文，提前中断 HTTP/1 写入可能会连带关闭连接。
		call.upload.stop()
		// 先关闭自有文件，再输出最终结果；上传错误与收尾错误都保留。
		if file != nil {
			if closeErr := file.Close(); closeErr != nil {
				err = errors.Join(err, fmt.Errorf("ossx: close file: %w", closeErr))
			}
		}
		c.finish(ctx, operation, req.Key, call.requestID, call.status, err, time.Since(start))
	}()
	sdkReq := &oss.PutObjectRequest{
		Bucket: new(c.bucket),
		Key:    new(req.Key),
		Body:   req.Body,
	}
	if req.ContentType != "" {
		sdkReq.ContentType = new(req.ContentType)
	}
	response, err := c.sdk.PutObject(callCtx, sdkReq, call.options)
	if response != nil {
		result = PutObjectResult{
			RequestID: call.requestID,
			ETag:      oss.ToString(response.ETag),
			VersionID: oss.ToString(response.VersionId),
		}
	}
	return result, operationError(callCtx, operation, err)
}

// ObjectInfo 是 HEAD 返回的对象元数据，不下载文件正文。
type ObjectInfo struct {
	ContentLength int64  // 对象大小（字节）。
	ContentType   string // 对象 MIME 类型。
	ETag          string // 对象标识，不保证等于内容 MD5。
}

// HeadObject 将对象缺失映射为 ErrObjectNotFound，保留桶不存在、鉴权及网络错误。
// 成功响应缺少 Content-Length 时返回错误，显式为 0 时表示空对象。
func (c *Client) HeadObject(ctx context.Context, key string) (result ObjectInfo, err error) {
	if err = c.check(ctx); err != nil {
		return
	}
	callCtx, cancel := context.WithTimeout(ctx, c.requestTimeout)
	defer cancel()
	start := time.Now()
	call := ossCall{client: c.httpClient}
	defer func() {
		c.finish(ctx, "HeadObject", key, call.requestID, call.status, err, time.Since(start))
	}()
	response, err := c.sdk.HeadObject(callCtx, &oss.HeadObjectRequest{
		Bucket: new(c.bucket),
		Key:    new(key),
	}, call.options)
	if err != nil {
		if serviceErr, ok := errors.AsType[*oss.ServiceError](err); ok {
			// HEAD 无错误体时 SDK 使用 BadErrorResponse。状态码以实际 HTTP 状态为准，
			// 请求标识优先使用响应头并兼容 SDK 解析结果，同时区分缺少 OSS 标识的裸 404 网关响应。
			if serviceErr.Code == "NoSuchKey" ||
				(call.status == http.StatusNotFound && serviceErr.Code == "BadErrorResponse" && (call.requestID != "" || serviceErr.RequestID != "")) {
				err = errors.Join(ErrObjectNotFound, err)
			}
		}
		return result, operationError(callCtx, "HeadObject", err)
	}
	if response.Headers.Get("Content-Length") == "" {
		return result, errors.New("ossx: HeadObject: missing Content-Length")
	}
	return ObjectInfo{
		response.ContentLength,
		oss.ToString(response.ContentType),
		oss.ToString(response.ETag),
	}, nil
}

// DeleteObject 删除实例 Bucket 中指定 Key 的对象。对象已不存在时，OSS 仍返回成功。
// 开启版本控制时，OSS 为该 Key 创建删除标记，保留历史版本。
func (c *Client) DeleteObject(ctx context.Context, key string) error {
	if err := c.check(ctx); err != nil {
		return err
	}
	callCtx, cancel := context.WithTimeout(ctx, c.requestTimeout)
	defer cancel()
	start := time.Now()
	call := ossCall{client: c.httpClient}
	_, err := c.sdk.DeleteObject(callCtx, &oss.DeleteObjectRequest{
		Bucket: new(c.bucket),
		Key:    new(key),
	}, call.options)
	err = operationError(callCtx, "DeleteObject", err)
	c.finish(ctx, "DeleteObject", key, call.requestID, call.status, err, time.Since(start))
	return err
}

// PresignGetObject 本地签发 GET URL；调用方不得将签名 URL 写入日志。
// 有效期为 1 秒至 7 天；使用 STS 临时凭据时须不超过 12 小时并受凭据剩余期限限制。
// 动态凭据刷新耗时计入有效期；签名完成时若已过期则返回错误。
func (c *Client) PresignGetObject(ctx context.Context, key string, expires time.Duration) (string, error) {
	if err := c.check(ctx); err != nil {
		return "", err
	}
	if expires < time.Second || expires > 7*24*time.Hour {
		return "", errors.New("ossx: expiry must be between 1s and 7d")
	}
	callCtx, cancel := context.WithTimeout(ctx, c.requestTimeout)
	defer cancel()
	result, err := c.sdk.Presign(callCtx, &oss.GetObjectRequest{
		Bucket: new(c.bucket),
		Key:    new(key),
	}, oss.PresignExpires(expires))
	if err == nil {
		err = callCtx.Err()
	}
	if err != nil {
		return "", operationError(callCtx, "PresignGetObject", err)
	}
	// OSS V4 的签名时间和有效期以整秒表示。
	if time.Now().Unix() >= result.Expiration.Unix() {
		return "", errors.New("ossx: URL expired while signing")
	}
	return result.URL, nil
}

func operationError(ctx context.Context, operation string, err error) error {
	if err == nil {
		return nil
	}
	// SDK 解析错误响应正文时可能只保留取消原因的文本，补充原因但不丢弃 SDK 错误链。
	return fmt.Errorf("ossx: %s: %w", operation, sdk.AppendContextError(ctx, err))
}

func (c *Client) finish(ctx context.Context, operation, key, requestID string, status int, err error, duration time.Duration) {
	logit.AddDownstreamDurationAuto(ctx, downstreamType+"_"+c.name, duration)
	if !c.logRequests {
		return
	}
	code := ""
	if serviceErr, ok := errors.AsType[*oss.ServiceError](err); ok {
		// SDK 解析错误正文时可能覆盖状态和请求标识，仅用它补齐实际响应缺失的字段。
		if status == 0 {
			status = serviceErr.StatusCode
		}
		if requestID == "" {
			requestID = serviceErr.RequestID
		}
		code = serviceErr.Code
	}
	level := logit.InfoLevel
	if err != nil {
		code = nonemptyCode(code)
		level = logit.ErrorLevel
		if status >= 400 && status < 500 {
			level = logit.WarnLevel
		}
	} else if duration > c.slowThreshold {
		level = logit.WarnLevel
	}
	if !logit.LoggerFromContext(ctx).Enabled(level) {
		return
	}
	// 原始 SDK 错误可能带签名 URL 和响应正文，只记录结构化元数据。
	details := map[string]any{
		"operation":  operation,
		"bucket":     c.bucket,
		"key":        key,
		"status":     status,
		"request_id": requestID,
		"error_code": code,
	}
	logit.Output(ctx, level, 1, downstreamType, logit.DownstreamFields(downstreamType, c.name, duration, details)...)
}

func nonemptyCode(code string) string {
	if code == "" {
		return "client_error"
	}
	return code
}
