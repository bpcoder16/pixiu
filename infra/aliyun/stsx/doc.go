// Package stsx 封装阿里云 STS AssumeRole，与 ossx、esx 平行。
// 导入路径为 github.com/bpcoder16/pixiu/infra/aliyun/stsx。
// 本包只签发临时凭据，不感知 Bucket、上传场景或对象 Key，不缓存或自动续期。
//
// # 配置与调用
//
// Config.Name、Region 必填；AccessKeyID、AccessKeySecret 成对提供，
// 或注入与其互斥的 Credential。动态提供者须并发安全且返回非空 AK/SK，由调用方持有和关闭。
// Region 须由调用方填写合法的阿里云地域 ID（如 cn-shanghai），自定义 Endpoint 时也一样；New 仅校验非空与无首尾空白。
// New 只构造，不联网验活，并要求 http.DefaultTransport 保持为 *http.Transport；
// 克隆连接池时若每主机空闲连接上限未设置则默认使用 10 并保留宿主显式配置。
// Config.Endpoint 留空时按 Region 拼接公网地址 https://sts.<region>.aliyuncs.com。
// 使用 VPC、中心接入点（https://sts.aliyuncs.com）或其他特殊地址时，须按[STS 服务接入点]显式设置 Config.Endpoint，
// 例如上海 VPC 使用 https://sts-vpc.cn-shanghai.aliyuncs.com。
// 自定义地址须为不含凭据、查询或非根路径的 HTTP(S) URL。宿主机须保持系统时钟同步，以免签名校验失败。
// RequestTimeout 默认 60 秒，SlowThreshold 默认 500 毫秒，更短的 ctx 期限优先；不自动重试或跟随重定向。
//
// AssumeRoleRequest.RoleARN 必填。SessionName 留空默认为 sts-session，
// 非空时长度为 2～64 个字符，仅允许 ASCII 字母、数字和 .、@、-、_。
// Duration 必须为 15 分钟至 12 小时的整秒时长，实际允许的上限还受角色配置限制。
// Policy 留空时继承角色权限，非空时取策略权限与角色权限的交集。
// 非空策略须为合法 JSON，最多 2048 字节。含中文时也按 UTF-8 编码后的字节数计算。
// 调用者须有目标角色的 sts:AssumeRole 权限，目标角色的信任策略须允许调用者扮演。
//
// 用于 OSS 上传时，调用方可构造只允许对指定对象执行 oss:PutObject 的策略，再调用 AssumeRole。
// 返回的 Credentials 与 ossx.Info 由应用组合成响应。资源 Key 不应包含 RAM 通配符，
// 策略不能限制实际文件大小，业务须在上传确认时核验对象元数据。
// 角色 ARN、会话名和上传策略由业务管理，不放入 OSS 或 STS 的连接配置。
//
// 以下示例从部署配置取得 accessKeyID、accessKeySecret 和 roleARN，
// ctx 为请求上下文，policy 为业务构造的非空授权策略。
//
//	client, err := stsx.New(stsx.Config{
//		Name:            "upload",
//		Region:          "cn-shanghai",
//		AccessKeyID:     accessKeyID,
//		AccessKeySecret: accessKeySecret,
//	})
//	if err != nil {
//		return err
//	}
//	defer client.Close()
//	token, err := client.AssumeRole(ctx, stsx.AssumeRoleRequest{
//		RoleARN:     roleARN,
//		SessionName: "upload-session",
//		Duration:    30 * time.Minute,
//		Policy:      policy,
//	})
//	if err != nil {
//		return err
//	}
//	_ = token.Expiration
//
// # 错误、日志与生命周期
//
// 仅 HTTP 2xx 响应可能成功。SDK 错误可用 errors.As 识别，可能包含敏感原文，勿直接记录。
// 取消或超时时，标准 context 错误和自定义原因均可用 errors.Is 判断。
// OptLogRequests(true) 开启 AliyunSTS 结果日志，详情仅记录 operation、status、request_id、error_code，
// 不记录凭据、Policy 或原始错误。logit.WithStart(ctx) 启用的下游耗时独立于日志开关，
// 汇总字段为 AliyunSTS_<Name>_<序号>_duration_ms。
// 生产环境须关闭 dara 和凭据库的进程级 DEBUG。SDK 调试日志不受 OptLogRequests 控制，
// 可能包含 Policy 和签名请求头。
// 官方 Credential.GetCredential 不接收 ctx，已开始的刷新不能保证立即取消，
// 调用方应为动态凭据提供者配置自己的网络超时。
//
// NewNamed/NewDefault 仅在启动阶段串行初始化，Named/Default 在未初始化或 CloseAll 后 panic。
// 共享实例统一关闭 CloseAll；独立 New 的实例自行 Close，不受 CloseAll 影响。
// Close 幂等且不排空在途请求；先停止并等待使用方，最后关闭日志。
//
// [STS 服务接入点]: https://help.aliyun.com/zh/ram/developer-reference/api-sts-2015-04-01-endpoint
package stsx
