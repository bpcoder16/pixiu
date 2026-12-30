package sdk

import (
	"encoding/json"
	"errors"
	"time"

	"github.com/alibabacloud-go/tea/tea"
	"github.com/bpcoder16/pixiu/logit"
)

// TeaLogResult 包含 ES 和 STS 写结果日志时使用的公共字段和级别。
type TeaLogResult struct {
	Status    int
	RequestID string
	ErrorCode string
	Level     logit.Level
}

// ClassifyTeaResult 优先使用实际 HTTP 状态，仅从 Tea 错误中提取可记录的字段。
func ClassifyTeaResult(status int, requestID string, err error, duration, slowThreshold time.Duration) TeaLogResult {
	result := TeaLogResult{
		Status:    status,
		RequestID: LogIdentifier(requestID, ""),
		Level:     logit.InfoLevel,
	}
	if err == nil {
		if duration > slowThreshold {
			result.Level = logit.WarnLevel
		}
		return result
	}
	if sdkErr, ok := errors.AsType[*tea.SDKError](err); ok {
		if result.Status == 0 {
			result.Status = tea.IntValue(sdkErr.StatusCode)
		}
		result.ErrorCode = tea.StringValue(sdkErr.Code)
		// 分开解析两个字段，避免 RequestId 类型异常时跳过 Code 的类型校验。
		var data struct {
			RequestID json.RawMessage `json:"RequestId"`
			Code      json.RawMessage `json:"Code"`
		}
		if json.Unmarshal([]byte(tea.StringValue(sdkErr.Data)), &data) == nil {
			var id string
			if len(data.RequestID) == 0 || json.Unmarshal(data.RequestID, &id) == nil {
				result.RequestID = LogIdentifier(id, "")
			}
			// Tea 会将非字符串 Code 转为字符串，数字和布尔值也可能通过字符校验。
			if len(data.Code) > 0 && data.Code[0] != '"' {
				result.ErrorCode = ""
			}
		}
	}
	result.ErrorCode = LogIdentifier(result.ErrorCode, "client_error")
	result.Level = logit.ErrorLevel
	if result.Status >= 400 && result.Status < 500 {
		result.Level = logit.WarnLevel
	}
	return result
}

const maxLogIdentifierLen = 128

// LogIdentifier 仅用于结果日志，拒绝可能夹带签名 URL 的请求 ID 或错误码。
func LogIdentifier(value, fallback string) string {
	if value == "" || len(value) > maxLogIdentifierLen {
		return fallback
	}
	for i := 0; i < len(value); i++ {
		c := value[i]
		if c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' ||
			c == '.' || c == '-' || c == '_' {
			continue
		}
		return fallback
	}
	return value
}
