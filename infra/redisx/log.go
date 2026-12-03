package redisx

import (
	"context"
	"errors"
	"net"
	"strings"
	"time"

	"github.com/bpcoder16/pixiu/logit"
	"github.com/redis/go-redis/v9"
)

const downstreamRedisMessage = "Redis"

type loggerHook struct {
	name           string
	durationPrefix string
	slowThreshold  time.Duration
	logCommands    bool
	omitLogArgs    bool
}

var _ redis.Hook = (*loggerHook)(nil)

func newLoggerHook(cfg *Config) *loggerHook {
	// 构造时固定耗时前缀，避免逐条命令重复拼接。
	return &loggerHook{
		name:           cfg.Name,
		durationPrefix: downstreamRedisMessage + "_" + cfg.Name,
		slowThreshold:  cfg.SlowThreshold,
		logCommands:    cfg.LogCommands,
		omitLogArgs:    cfg.OmitLogArgs,
	}
}

func (*loggerHook) DialHook(next redis.DialHook) redis.DialHook { return next }

func (h *loggerHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		name := cmd.Name()
		if ctx.Value(startupPingKey{}) != nil || isInternalCommand(cmd) {
			return next(ctx, cmd)
		}
		begin := time.Now()
		err := next(ctx, cmd)
		elapsed := time.Since(begin)
		logit.AddDownstreamDurationAuto(ctx, h.durationPrefix, elapsed)
		h.logResult(ctx, elapsed, name, cmd, err)
		return err
	}
}

func (h *loggerHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		// 仅观测时去掉事务包装，驱动仍接收完整的命令序列。
		batch := cmds
		transaction := len(cmds) >= 2 && cmds[0].Name() == "multi" && cmds[len(cmds)-1].Name() == "exec"
		if transaction {
			batch = cmds[1 : len(cmds)-1]
		}
		if ctx.Value(startupPingKey{}) != nil || allInternal(batch) {
			return next(ctx, cmds)
		}
		begin := time.Now()
		err := next(ctx, cmds)
		elapsed := time.Since(begin)
		logit.AddDownstreamDurationAuto(ctx, h.durationPrefix, elapsed)
		h.logBatch(ctx, elapsed, batch, transaction, err)
		return err
	}
}

// isInternalCommand 识别无需独立记录日志和耗时的连接握手命令。
// 按命令名及 CLIENT 子命令名匹配，不区分大小写；业务显式调用同名握手命令也会被过滤。
func isInternalCommand(cmd redis.Cmder) bool {
	switch strings.ToLower(cmd.Name()) {
	case "hello", "auth", "select", "readonly":
		return true
	case "client":
		args := cmd.Args()
		if len(args) < 2 {
			return false
		}
		var subcommand string
		switch arg := args[1].(type) {
		case string:
			subcommand = arg
		case []byte:
			subcommand = string(arg)
		}
		// 只过滤驱动使用的握手子命令，保留 LIST、UNBLOCK 等业务命令的观测。
		switch strings.ToLower(subcommand) {
		case "setname", "setinfo", "maint_notifications":
			return true
		}
	}
	return false
}

func allInternal(cmds []redis.Cmder) bool {
	if len(cmds) == 0 {
		return true
	}
	for _, cmd := range cmds {
		if !isInternalCommand(cmd) {
			return false
		}
	}
	return true
}

func (h *loggerHook) logResult(ctx context.Context, elapsed time.Duration, command string, cmd redis.Cmder, err error) {
	status := "ok"
	if errors.Is(err, redis.Nil) {
		status = "miss"
	} else if err != nil {
		status = "error"
	}
	level, enabled := h.level(ctx, elapsed, status)
	if !enabled {
		return
	}
	details := map[string]any{
		"command":    strings.ToLower(command),
		"status":     status,
		"error_type": classifyError(err),
		"error_code": redisErrorCode(err),
	}
	h.addCommandArgs(details, cmd)
	fields := logit.DownstreamFields(downstreamRedisMessage, h.name, elapsed, details)
	logit.Output(ctx, level, 0, downstreamRedisMessage, fields...)
}

func (h *loggerHook) addCommandArgs(details map[string]any, cmd redis.Cmder) {
	if h.omitLogArgs {
		return
	}
	args := cmd.Args()
	if len(args) <= 1 {
		details["args"] = []any{}
		return
	}
	details["args"] = args[1:]
}

func (h *loggerHook) logBatch(ctx context.Context, elapsed time.Duration, cmds []redis.Cmder, transaction bool, resultErr error) {
	misses, failures := 0, 0
	var firstError error
	for _, cmd := range cmds {
		err := cmd.Err()
		switch {
		case errors.Is(err, redis.Nil):
			misses++
		case err != nil:
			failures++
			if firstError == nil {
				firstError = err
			}
		}
	}
	// 连接或事务包装层失败时，业务命令可能都没有独立的错误。
	if firstError == nil && resultErr != nil && !errors.Is(resultErr, redis.Nil) {
		firstError = resultErr
		failures = 1
	}
	if misses == 0 && errors.Is(resultErr, redis.Nil) {
		misses = 1
	}
	status := "ok"
	if firstError != nil {
		status = "error"
	} else if misses > 0 {
		status = "miss"
	}
	level, enabled := h.level(ctx, elapsed, status)
	if !enabled {
		return
	}
	details := map[string]any{
		"command":     "pipeline",
		"status":      status,
		"error_type":  classifyError(firstError),
		"error_code":  redisErrorCode(firstError),
		"count":       len(cmds),
		"misses":      misses,
		"errors":      failures,
		"transaction": transaction,
	}
	commands := make([]map[string]any, 0, len(cmds))
	for _, cmd := range cmds {
		// 混合批量中也不能把 AUTH 等握手命令的参数写入日志。
		if isInternalCommand(cmd) {
			continue
		}
		entry := map[string]any{
			"command": strings.ToLower(cmd.Name()),
		}
		h.addCommandArgs(entry, cmd)
		commands = append(commands, entry)
	}
	details["commands"] = commands
	fields := logit.DownstreamFields(downstreamRedisMessage, h.name, elapsed, details)
	logit.Output(ctx, level, 0, downstreamRedisMessage, fields...)
}

func (h *loggerHook) level(ctx context.Context, elapsed time.Duration, status string) (logit.Level, bool) {
	var level logit.Level
	switch {
	case status == "error":
		level = logit.ErrorLevel
	case elapsed > h.slowThreshold:
		level = logit.WarnLevel
	case h.logCommands:
		level = logit.InfoLevel
	default:
		return 0, false
	}
	return level, logit.LoggerFromContext(ctx).Enabled(level)
}

func classifyError(err error) string {
	if err == nil || errors.Is(err, redis.Nil) {
		return ""
	}
	if errors.Is(err, context.Canceled) {
		return "canceled"
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return "timeout"
	}
	if networkError, ok := errors.AsType[net.Error](err); ok {
		if networkError.Timeout() {
			return "timeout"
		}
		return "network"
	}
	if _, ok := errors.AsType[redis.Error](err); ok {
		return "redis"
	}
	return "other"
}

func redisErrorCode(err error) string {
	redisErr, ok := errors.AsType[redis.Error](err)
	if !ok {
		return ""
	}
	// 仅输出已知错误码，避免自定义错误的首词把原始错误信息带入日志。
	code, _, _ := strings.Cut(redisErr.Error(), " ")
	switch code {
	case "ERR", "WRONGTYPE", "NOAUTH", "WRONGPASS", "NOPERM", "OOM", "BUSY",
		"NOSCRIPT", "LOADING", "READONLY", "MASTERDOWN", "MISCONF", "EXECABORT", "NOREPLICAS":
		return code
	default:
		return ""
	}
}
