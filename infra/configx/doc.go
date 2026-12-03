// Package configx 提供 YAML、TOML、JSON 文件的结构体解析与全局命名配置。
//
// 依赖 Viper，统一使用 mapstructure 标签；未知字段通过 UnmarshalExact 报错，
// 缺失字段保留零值，禁用弱类型转换；字符串转 int/bool、bool 转 int 等会报错。
// 保留 Viper 默认的时长和逗号分隔切片解码 hook。JSON 保留数字精度再映射。
// 整数字段拒绝浮点数（包括 1.0）及超出目标类型范围的整数。
// 浮点字段沿用 Viper 和 mapstructure 的转换规则。超出 float32 范围的值可能变成 +Inf 或 -Inf，
// 解析仍可成功。需要更大范围或更高精度时，建议使用 float64 并由业务校验数值是否有限及符合预期范围。
// time.Duration 接受 int64 范围内的整数纳秒或带单位的字符串，如 "1.5s"。
// JSON 数字不经过字符串 hook，不隐式转为字符串。
// 结构体字段和标签匹配忽略大小写。Viper 会将动态 map 的字符串键转为小写，
// 例如配置中的 HTTP_PROXY 应通过 Env["http_proxy"] 读取。需保留大小写的标识可存为字段值。
// 同一对象中的不同键名若转为小写后相同则报错，动态 map 也遵循此规则。
// 不隐式执行业务校验或填充默认值。
// 结构体映射保留源数据中的 null、空对象和字面键名，不经点号路径展开。
//
// 以下示例需导入 github.com/bpcoder16/pixiu/infra/configx：
//
//	type ServerConfig struct {
//	    Addr string `mapstructure:"addr"`
//	    Port int    `mapstructure:"port"`
//	}
//	parsed, err := configx.Parse[ServerConfig]("./conf/server.yaml")
//	if err != nil {
//	    return err
//	}
//	_ = parsed.Port
//
//	if err := configx.Load[ServerConfig]("server", "./conf/server.yaml"); err != nil {
//	    return err
//	}
//	cfg, err := configx.Get[ServerConfig]("server")
//	if err != nil {
//	    return err
//	}
//	_ = cfg.Port
//	optional := configx.GetOrZero[ServerConfig]("optional")
//	_ = optional.Port
//
// Parse 和 Load 的 T 必须是结构体。文件后缀忽略大小写，支持 .yaml、.yml、.toml、.json；
// 相对路径基于工作目录。Parse 每次重新读取文件，返回独立的配置指针，不注册全局配置。
// Load 复用 Parse 解析并注册，加载失败不注册，成功后同名配置不得覆盖或重新加载。
// Get 不重新读取文件，每次返回同一共享指针；GetOrZero 获取失败时返回 new(T)，
// 不占用名称，不与其他兜底对象共享数据，map、slice 和指针字段保持 nil。
//
// 注册和查询并发安全，配置内容不保证不可变；共享指针的并发读写由调用方协调。
// 建议启动阶段完成加载和必要调整，业务组件获取一次后保存指针。
// 不提供配置合并、环境变量覆盖、热更新、文件写回或 JSON5 支持。
package configx
