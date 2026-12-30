package percentx

import (
	"errors"
	"math"
	"strconv"
	"strings"
)

var (
	// ErrInvalidPercent 表示百分比缺少 % 后缀，或数值不是带可选负号的整数或一至两位小数。
	ErrInvalidPercent = errors.New("percentx: invalid percent format")
	// ErrPercentOverflow 表示百分比转换为万分之一整数后超出 int64 范围。
	ErrPercentOverflow = errors.New("percentx: percent overflows int64")
)

// Format 将万分之一整数转换为百分比字符串，最多两位小数并去除末尾零。
// 例如 1000 返回 10%，-1001 返回 -10.01%；支持 int64 完整范围，不使用浮点运算。
func Format(value int64) string {
	whole, fraction := value/100, value%100
	// int64 最小值对应 "-92233720368547758.08%"（22 字节），24 字节栈缓冲覆盖全部取值。
	var buf [24]byte
	b := buf[:0]
	if value < 0 {
		// 拆分后再取反，避免直接对 int64 最小值取反溢出，并保留不足 1% 时的负号。
		b = append(b, '-')
		whole, fraction = -whole, -fraction
	}
	b = strconv.AppendInt(b, whole, 10)
	if fraction != 0 {
		b = append(b, '.', byte('0'+fraction/10))
		if rem := fraction % 10; rem != 0 {
			b = append(b, byte('0'+rem))
		}
	}
	b = append(b, '%')
	return string(b)
}

// Parse 将带 % 后缀的百分比字符串转换为万分之一整数，例如 -10.01% 返回 -1001。
// 接受整数或一至两位小数、前导负号和前导零；负零返回 0，不限制在 0% 至 100%。
// 不清理空白，不接受正号、科学计数法或多余小数位，不舍入。
// 失败返回 0 和 ErrInvalidPercent 或 ErrPercentOverflow，可用 errors.Is 判断。
func Parse(value string) (int64, error) {
	percentage, ok := strings.CutSuffix(value, "%")
	if !ok {
		return 0, ErrInvalidPercent
	}
	digits, negative := strings.CutPrefix(percentage, "-")
	whole, fraction, hasDot := strings.Cut(digits, ".")
	if whole == "" || (hasDot && (fraction == "" || len(fraction) > 2)) {
		return 0, ErrInvalidPercent
	}

	limit := uint64(math.MaxInt64)
	if negative {
		// 负数的最大绝对值比正数上限大 1。
		limit = uint64(math.MaxInt64) + 1
	}

	var scaled uint64
	overflow := false
	// 发生溢出时不提前返回，继续校验剩余字节，保证 ErrInvalidPercent 优先于 ErrPercentOverflow。
	for _, part := range [2]string{whole, fraction} {
		for i := range len(part) {
			c := part[i]
			if c < '0' || c > '9' {
				return 0, ErrInvalidPercent
			}
			if !overflow {
				d := uint64(c - '0')
				if scaled > (limit-d)/10 {
					overflow = true
				} else {
					scaled = scaled*10 + d
				}
			}
		}
	}
	if overflow {
		return 0, ErrPercentOverflow
	}

	// 小数不足两位时按万分之一补齐倍率（0 位乘 100，1 位乘 10）。
	switch len(fraction) {
	case 0:
		if scaled > limit/100 {
			return 0, ErrPercentOverflow
		}
		scaled *= 100
	case 1:
		if scaled > limit/10 {
			return 0, ErrPercentOverflow
		}
		scaled *= 10
	}

	if negative {
		// 使用无符号取补再转为 int64，统一覆盖负零与 math.MinInt64。
		return int64(-scaled), nil
	}
	return int64(scaled), nil
}
