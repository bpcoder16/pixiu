package sdk

import (
	"encoding/json"
	"errors"
	"regexp"
	"time"

	"github.com/alibabacloud-go/tea/tea"
	"github.com/bpcoder16/pixiu/logit"
)

var teaErrorCode = regexp.MustCompile(`^[A-Za-z0-9_.-]+$`)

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
		RequestID: requestID,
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
		// Tea 会把缺失的错误码、对象和数组转成文本。核对原始类型，避免把正文写入日志。
		var data struct {
			RequestID string          `json:"RequestId"`
			Code      json.RawMessage `json:"Code"`
		}
		if json.Unmarshal([]byte(tea.StringValue(sdkErr.Data)), &data) == nil {
			result.RequestID = data.RequestID
		}
		code := tea.StringValue(sdkErr.Code)
		if (len(data.Code) == 0 || data.Code[0] == '"') && teaErrorCode.MatchString(code) {
			result.ErrorCode = code
		}
	}
	if result.ErrorCode == "" {
		result.ErrorCode = "client_error"
	}
	result.Level = logit.ErrorLevel
	if result.Status >= 400 && result.Status < 500 {
		result.Level = logit.WarnLevel
	}
	return result
}
