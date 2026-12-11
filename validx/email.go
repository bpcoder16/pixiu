package validx

import "strings"

// IsEmail 检查常用的 ASCII 邮箱格式，不验证邮箱是否存在。
// 仅接受未加引号的 dot-atom 本地部分和至少两段的 ASCII 域名；
// 本地部分最多 64 字节，完整地址最多 254 字节。
// 不接受显示名称、注释、地址列表、IP 字面量域名或原始 Unicode 邮箱。
func IsEmail(s string) bool {
	if len(s) == 0 || len(s) > 254 {
		return false
	}
	local, domain, ok := strings.Cut(s, "@")
	if !ok || len(local) == 0 || len(local) > 64 {
		return false
	}
	for i := 0; i < len(local); i++ {
		c := local[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') {
			continue
		}
		// 一个或多个 atext 字符组成一个 atom。点只能分隔 atom，如 user.name 中的 user 和 name。
		if c == '.' && i > 0 && i+1 < len(local) && local[i-1] != '.' {
			continue
		}
		// RFC 5322 §3.2.3 中的 atext 指可直接用于 atom 的单个字符，
		// 包括 ASCII 字母、数字和以下符号，无需加引号。
		if strings.IndexByte("!#$%&'*+-/=?^_`{|}~", c) < 0 {
			return false
		}
	}
	return strings.Contains(domain, ".") && validHostname(domain)
}
