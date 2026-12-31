// Package env 提供独立于启动方式的应用运行环境，供 HTTP、命令行等应用复用。
// 本包依赖标准库和 netx，不读取配置文件；配置加载和组件初始化由上层负责。
//
// 启动入口准备好配置和已存在且可列举、可遍历的目录后调用（需导入
// github.com/bpcoder16/pixiu/infra/env）：
//
//	if err := env.Init(env.Config{
//	    AppName:       "example-cmd",
//	    RunMode:       env.RunModeRelease,
//	    TimeLocation:  "Asia/Shanghai",
//	    ConfigDirPath: "/etc/example-cmd",
//	    LocalIP:       "192.0.2.10",
//	}); err != nil {
//	    panic(err)
//	}
//	_ = env.AppName()
//	_ = env.RunMode()
//	_ = env.TimeLocation()
//	_ = env.ConfigDirPath()
//	_ = env.LocalIP()
//	_ = env.RootDirPath()
//
// AppName 不能为空或全为空白。其他值原样保存，不裁剪首尾空白，不限制字符集。
// 用作目录名、文件名或外部标识时，由调用方按用途校验。
// RunMode 只接受 debug、test、release。
// TimeLocation 必填并通过 time.LoadLocation 解析，不内嵌时区数据库。
// 配置为 "Local" 时，快照保存解析时的 time.Local 指针。
//
// Config.ConfigDirPath 由调用方提供。若从文件解析 Config，调用方应在解析后、调用 Init 前
// 显式覆盖该字段，因为文件中的字面键 "-" 可能匹配 mapstructure:"-" 标签。
// 配置目录必须是已存在且当前进程可列举、可遍历的绝对目录，校验后原样保存，不清理路径。
// 符号链接校验其目标目录。只试读一个目录条目验证列举权限，空目录有效。
// 不要求目录可写，不递归检查子目录或文件内容读取权限。后续文件访问仍由使用方处理错误。
// 目录关闭失败会合并到校验错误中并保留错误链，不发布环境。
//
// LocalIP 非空时仅用 net.ParseIP 校验 IPv4 或 IPv6 地址格式，校验通过后原样保存。
// 允许回环地址和未指定地址，不要求全局单播，不检查地址是否属于本机。
// 不接受带端口、CIDR 前缀长度、首尾空白或 IPv6 区域标识（如 fe80::1%en0）的输入。
//
// LocalIP 为空字符串时，先调用 netx.LocalIPv4，失败后调用 netx.LocalIPv6。
// 自动探测按 netx 规则筛选全局单播地址，不保证选中主网卡或默认出站地址。
// 两次查询均失败时保留空值，不阻止初始化。探测结果只写入快照，不修改输入配置。
//
// 显式配置和自动探测均不检查网络可达性。
// 依赖特定 IP 的应用应显式配置。仅要求非空时，可在初始化后检查 LocalIP()。
//
// RootDirPath 保存 Init 时通过 os.Getwd 获取的工作目录绝对路径，获取失败不发布环境。
// 初始化后切换工作目录不会更新快照。本包不切换工作目录，也不修改 time.Local。
// 启动时如需调用 os.Chdir 或修改 time.Local，应与 Init 串行执行。
// 时区设置应在其他 goroutine 读写 time.Local 前完成。
//
// 全部校验成功后原子发布环境快照，并发初始化只有一次成功；任何启动入口
// 再次初始化都返回 ErrAlreadyInitialized。校验失败不发布环境，允许修正后重试。
// 初始化前调用读取方法会 panic，成功后可并发读取。修改输入配置不会更新环境。
// 本包不提供重置或热更新，不初始化其他组件。
package env
