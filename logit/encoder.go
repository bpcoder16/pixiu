package logit

import (
	"encoding/json"
	"math"
	"strconv"
	"time"
)

// timestampLayout 统一日志前缀与 Time 字段的固定毫秒 ISO 8601/RFC 3339 格式。
const timestampLayout = "2006-01-02T15:04:05.000Z07:00"

// appendTimestamp 按 timestampLayout 直接写入数字，年份或时区小时超出固定位宽时回退到标准库。
func appendTimestamp(buf []byte, t time.Time) []byte {
	const maxFastZoneOffsetSec = 100 * 3600
	_, offset := t.Zone()
	if offset <= -maxFastZoneOffsetSec || offset >= maxFastZoneOffsetSec {
		return t.AppendFormat(buf, timestampLayout)
	}
	year, month, day := t.Date()
	if year < 0 || year > 9999 {
		return t.AppendFormat(buf, timestampLayout)
	}
	hour, min, sec := t.Clock()
	ms := t.Nanosecond() / 1_000_000

	var tmp [29]byte
	tmp[0] = byte('0' + year/1000)
	tmp[1] = byte('0' + (year/100)%10)
	tmp[2] = byte('0' + (year/10)%10)
	tmp[3] = byte('0' + year%10)
	tmp[4] = '-'
	tmp[5] = byte('0' + month/10)
	tmp[6] = byte('0' + month%10)
	tmp[7] = '-'
	tmp[8] = byte('0' + day/10)
	tmp[9] = byte('0' + day%10)
	tmp[10] = 'T'
	tmp[11] = byte('0' + hour/10)
	tmp[12] = byte('0' + hour%10)
	tmp[13] = ':'
	tmp[14] = byte('0' + min/10)
	tmp[15] = byte('0' + min%10)
	tmp[16] = ':'
	tmp[17] = byte('0' + sec/10)
	tmp[18] = byte('0' + sec%10)
	tmp[19] = '.'
	tmp[20] = byte('0' + ms/100)
	tmp[21] = byte('0' + (ms/10)%10)
	tmp[22] = byte('0' + ms%10)

	if offset == 0 {
		tmp[23] = 'Z'
		return append(buf, tmp[:24]...)
	}
	// 与标准库 stdISO8601ColonTZ 一致：按截断后的整分钟决定符号。
	zone := offset / 60
	if zone < 0 {
		tmp[23] = '-'
		zone = -zone
	} else {
		tmp[23] = '+'
	}
	zh := zone / 60
	zm := zone % 60
	tmp[24] = byte('0' + zh/10)
	tmp[25] = byte('0' + zh%10)
	tmp[26] = ':'
	tmp[27] = byte('0' + zm/10)
	tmp[28] = byte('0' + zm%10)
	return append(buf, tmp[:29]...)
}

// Encoder 负责把一条日志记录的各部分按顺序追加进字节缓冲。
// 全部方法以 append 风格工作,编码过程零中间对象分配。
// 包外自定义实现仅支持包装或嵌入内置编码器,由内置编码器处理 Field；
// Field 的内部值不开放给包外独立实现字段编码。
type Encoder interface {
	// AppendPrefix 追加行前缀(级别、时间,以及调用方已解析好的 caller)。
	AppendPrefix(buf []byte, level Level, now time.Time, caller string) []byte
	// AppendField 追加一个字段(f 已完成 Defer 求值与脱敏)。
	AppendField(buf []byte, f Field) []byte
	// AppendMessage 追加消息体。
	AppendMessage(buf []byte, msg string) []byte
	// Finish 追加行尾(如换行符)。
	Finish(buf []byte) []byte
}

// callerPrefixEncoder 仅供内置编码器使用:把已裁剪的 file 与 line 直接写入行缓冲,
// 避免为 caller 额外拼接字符串。line < 0 表示定位失败,只写 file("unknown")。
// 自定义 Encoder 仍走公开的 AppendPrefix(caller string) 契约。
type callerPrefixEncoder interface {
	appendPrefixCaller(buf []byte, level Level, now time.Time, file string, line int) []byte
}

// TextEncoder 输出以下格式的文本行:
//
//	INFO: 2026-09-14T18:00:00.000+08:00 main.go:42 uid=[42] msg=[user login]
type TextEncoder struct{}

// DefaultTextEncoder 是共享的文本编码器实例(无状态,可复用)。
var DefaultTextEncoder = TextEncoder{}

// AppendPrefix 实现 Encoder。
func (TextEncoder) AppendPrefix(buf []byte, level Level, now time.Time, caller string) []byte {
	buf = append(buf, level.String()...)
	buf = append(buf, ": "...)
	buf = appendTimestamp(buf, now)
	if caller != "" {
		buf = append(buf, ' ')
		buf = append(buf, caller...)
	}
	return append(buf, ' ')
}

func (e TextEncoder) appendPrefixCaller(buf []byte, level Level, now time.Time, file string, line int) []byte {
	buf = e.AppendPrefix(buf, level, now, "")
	if file == "" && line < 0 {
		return buf
	}
	buf = append(buf, file...)
	if line >= 0 {
		buf = append(buf, ':')
		buf = strconv.AppendInt(buf, int64(line), 10)
	}
	return append(buf, ' ')
}

// AppendField 实现 Encoder。
func (TextEncoder) AppendField(buf []byte, f Field) []byte {
	buf = appendTextString(buf, f.Key)
	buf = append(buf, "=["...)
	buf = appendFieldValue(buf, f)
	return append(buf, "] "...)
}

// AppendMessage 实现 Encoder。
func (TextEncoder) AppendMessage(buf []byte, msg string) []byte {
	buf = append(buf, msgKey+"=["...)
	buf = appendTextString(buf, msg)
	return append(buf, ']')
}

// Finish 实现 Encoder:裁掉行尾多余分隔空格后换行。
func (TextEncoder) Finish(buf []byte) []byte {
	if n := len(buf); n > 0 && buf[n-1] == ' ' {
		buf = buf[:n-1]
	}
	return append(buf, '\n')
}

// appendFieldValue 按字段类型选择零反射的序列化路径。
func appendFieldValue(buf []byte, f Field) []byte {
	switch f.typ {
	case boolType:
		return strconv.AppendBool(buf, f.num == 1)
	case int64Type:
		return strconv.AppendInt(buf, int64(f.num), 10)
	case uint64Type:
		return strconv.AppendUint(buf, f.num, 10)
	case float64Type:
		return strconv.AppendFloat(buf, math.Float64frombits(f.num), 'f', -1, 64)
	case strType, errType:
		return appendTextString(buf, f.str)
	case durationType:
		// 时长以毫秒浮点数输出,固定保留三位小数。
		return strconv.AppendFloat(buf, float64(int64(f.num))/float64(time.Millisecond), 'f', 3, 64)
	case timeType:
		return appendTimestamp(buf, f.val.(time.Time))
	case reflectType:
		b, failure := marshalAny(f.val)
		if b == nil {
			return appendTextString(buf, failure)
		}
		return appendTextString(buf, string(b))
	}
	return append(buf, "<?>"...)
}

// 文本日志的 Any 沿用 json.Marshal。自定义序列化和错误格式化都可能 panic，
// 失败时返回 nil 和待转义的文本，避免破坏当前记录。
func marshalAny(value any) (data []byte, failure string) {
	defer func() {
		if recover() != nil {
			data = nil
			failure = fieldPanicValue
		}
	}()
	b, err := json.Marshal(value)
	if err != nil {
		return nil, err.Error()
	}
	return b, ""
}

const textHexDigits = "0123456789abcdef"

// appendTextString 转义会破坏单行或方括号边界的字节。非 ASCII 内容原样保留;
// 控制字符使用可读短转义或 \xNN,保证普通字段不额外产生物理换行。
func appendTextString(dst []byte, s string) []byte {
	start := 0
	for i := 0; i < len(s); i++ {
		b := s[i]
		if b >= 0x20 && b != 0x7f && b != '\\' && b != ']' {
			continue
		}
		dst = append(dst, s[start:i]...)
		switch b {
		case '\\', ']':
			dst = append(dst, '\\', b)
		case '\n':
			dst = append(dst, '\\', 'n')
		case '\r':
			dst = append(dst, '\\', 'r')
		case '\t':
			dst = append(dst, '\\', 't')
		case '\b':
			dst = append(dst, '\\', 'b')
		case '\f':
			dst = append(dst, '\\', 'f')
		default:
			dst = append(dst, '\\', 'x', textHexDigits[b>>4], textHexDigits[b&0x0f])
		}
		start = i + 1
	}
	dst = append(dst, s[start:]...)
	return dst
}
