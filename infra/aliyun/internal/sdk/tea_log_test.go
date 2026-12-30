package sdk

import (
	"strings"
	"testing"
	"time"

	"github.com/alibabacloud-go/tea/tea"
	"github.com/bpcoder16/pixiu/logit"
)

func TestClassifyTeaResultErrorCode(t *testing.T) {
	maxValid := strings.Repeat("a", maxLogIdentifierLen)
	tooLong := strings.Repeat("a", maxLogIdentifierLen+1)
	for _, tc := range []struct {
		code string
		data string
		want string
	}{
		{"Access.Denied_1-a", `{"Code":"Access.Denied_1-a","RequestId":"id"}`, "Access.Denied_1-a"},
		{maxValid, `{"Code":"` + maxValid + `","RequestId":"id"}`, maxValid},
		{tooLong, `{"Code":"` + tooLong + `","RequestId":"id"}`, "client_error"},
		{"123", `{"Code":"123","RequestId":"id"}`, "123"},
		{"123", `{"Code":123,"RequestId":"id"}`, "client_error"},
		{"true", `{"code":true,"RequestId":"id"}`, "client_error"},
		{"map[token:secret]", `{"Code":{"token":"secret"},"RequestId":"id"}`, "client_error"},
		{"[secret]", `{"Code":["secret"],"RequestId":"id"}`, "client_error"},
		{"bad code", `{"RequestId":"id"}`, "client_error"},
		{"错误", `{"RequestId":"id"}`, "client_error"},
		{"", `{"RequestId":"id"}`, "client_error"},
	} {
		err := &tea.SDKError{
			Code: new(tc.code),
			Data: new(tc.data),
		}
		got := ClassifyTeaResult(403, "", err, time.Millisecond, time.Second)
		if got.ErrorCode != tc.want || got.RequestID != "id" || got.Level != logit.WarnLevel {
			t.Errorf("响应 %s 的日志分类 = %+v，期望错误码 %q 并保留请求 ID 和级别", tc.data, got, tc.want)
		}
	}
}

func TestClassifyTeaResultRequestID(t *testing.T) {
	maxID := strings.Repeat("a", 128)
	for _, tc := range []struct {
		id   string
		want string
	}{
		{"Req.1-a_b", "Req.1-a_b"},
		{maxID, maxID},
		{maxID + "b", ""},
		{"https://example.test/?Signature=secret", ""},
	} {
		success := ClassifyTeaResult(200, tc.id, nil, time.Millisecond, time.Second)
		if success.RequestID != tc.want || success.ErrorCode != "" {
			t.Errorf("成功日志请求 ID %q 过滤错误: %+v", tc.id, success)
		}
		err := &tea.SDKError{
			Code: new("AccessDenied"),
			Data: new(`{"RequestId":"` + tc.id + `"}`),
		}
		failure := ClassifyTeaResult(403, "", err, time.Millisecond, time.Second)
		if failure.RequestID != tc.want || failure.ErrorCode != "AccessDenied" {
			t.Errorf("失败日志请求 ID %q 过滤错误: %+v", tc.id, failure)
		}
	}
}

func TestClassifyTeaResultInvalidRequestID(t *testing.T) {
	for _, tc := range []struct {
		data string
		want string
	}{
		{`{"Code":123,"RequestId":456}`, "client_error"},
		{`{"RequestId":456,"Code":123}`, "client_error"},
		{`{"RequestId":456,"Code":"123"}`, "123"},
	} {
		err := &tea.SDKError{
			Code: new("123"),
			Data: new(tc.data),
		}
		got := ClassifyTeaResult(403, "response-id", err, time.Millisecond, time.Second)
		if got.RequestID != "response-id" || got.ErrorCode != tc.want {
			t.Errorf("请求 ID 类型异常时仍须独立校验错误码: %s 得到 %+v，期望错误码 %q", tc.data, got, tc.want)
		}
	}
}
