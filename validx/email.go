package validx

import "strings"

// IsEmail 检查常用的 ASCII 邮箱格式，不验证邮箱是否存在。
// 仅接受未加引号的 dot-atom 本地部分和至少两段的 ASCII 域名；
// 本地部分最多 64 字节，完整地址最多 254 字节。
// 不接受显示名称、注释、地址列表、方括号包裹的 IP 字面量或原始 Unicode 邮箱。
// 域名允许纯数字段，不检查顶级域名清单，例如 user@127.0.0.1 可以通过。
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
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9':
			continue
		case c == '.':
			// 点只能分隔两个非空的 atom。
			if i == 0 || i == len(local)-1 || local[i-1] == '.' {
				return false
			}
		default:
			if strings.IndexByte("!#$%&'*+-/=?^_`{|}~", c) < 0 {
				return false
			}
		}
	}
	return strings.Contains(domain, ".") && validHostname(domain)
}
