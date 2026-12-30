package moneyx

import (
	"math"
	"strconv"
	"strings"
)

// YuanToCent 将元金额转换为 int64 分金额，接受整数或一至两位小数，允许前导负号和前导零。
// 不清理空白、不接受正号或科学计数法、不舍入；负零转换为 0，失败返回 0 和可用 errors.Is 判断的错误。
// 去除可选负号后，依次检查结构与小数部分长度、ASCII 数字字符、分金额范围。
func YuanToCent(value string) (int64, error) {
	digits, negative := strings.CutPrefix(value, "-")
	whole, fraction, hasDot := strings.Cut(digits, ".")
	if whole == "" || (hasDot && (fraction == "" || len(fraction) > 2)) {
		return 0, ErrInvalidFormat
	}

	limit := uint64(math.MaxInt64)
	if negative {
		// 负数的最大绝对值比正数上限大 1。
		limit = uint64(math.MaxInt64) + 1
	}

	var cents uint64
	overflow := false
	// 发生溢出时不提前返回，继续校验剩余字节，保证 ErrInvalidCharacter 优先于 ErrOverflow。
	for _, part := range [2]string{whole, fraction} {
		for i := range len(part) {
			c := part[i]
			if c < '0' || c > '9' {
				return 0, ErrInvalidCharacter
			}
			if !overflow {
				d := uint64(c - '0')
				if cents > (limit-d)/10 {
					overflow = true
				} else {
					cents = cents*10 + d
				}
			}
		}
	}
	if overflow {
		return 0, ErrOverflow
	}

	// 小数不足两位时按分补齐倍率（0 位乘 100，1 位乘 10）。
	switch len(fraction) {
	case 0:
		if cents > limit/100 {
			return 0, ErrOverflow
		}
		cents *= 100
	case 1:
		if cents > limit/10 {
			return 0, ErrOverflow
		}
		cents *= 10
	}

	if negative {
		// 使用无符号取补再转为 int64，统一覆盖负零与 math.MinInt64。
		return int64(-cents), nil
	}
	return int64(cents), nil
}

// CentToYuan 将 int64 分金额转换为元字符串，固定保留两位小数，不损失精度，零输出为 "0.00"。
func CentToYuan(value int64) string {
	whole, fraction := value/100, value%100
	// int64 最小值对应 "-92233720368547758.08"（21 字节），24 字节栈缓冲覆盖全部取值。
	var buf [24]byte
	b := buf[:0]
	if value < 0 {
		// 先拆出整数和小数部分再取反，避免直接对 int64 最小值取反溢出。
		b = append(b, '-')
		whole, fraction = -whole, -fraction
	}
	b = strconv.AppendInt(b, whole, 10)
	b = append(b, '.', byte('0'+fraction/10), byte('0'+fraction%10))
	return string(b)
}
