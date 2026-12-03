package natsx

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/nats-io/nats.go/jetstream"
)

// namespaceValue 仅用于已校验的原始值；空 queue、Name 和过滤条件保持其原有语义。
// 不猜测调用方是否已加前缀，原始名称或主题本身也可能以 namespace 开头。
func namespaceValue(prefix, value string) string {
	if prefix == "" || value == "" {
		return value
	}
	return prefix + value
}

func namespaceSubjects(prefix string, subjects []string) []string {
	if prefix == "" || len(subjects) == 0 {
		return subjects
	}
	// 注册声明可跨客户端复用，不能在调用方的底层切片上追加前缀。
	result := slices.Clone(subjects)
	for i, subject := range result {
		result[i] = prefix + subject
	}
	return result
}

// 只有普通 Stream 的非空主题清单能直接证明全部配置主题归属同一 namespace。
func checkStreamSubjects(cfg jetstream.StreamConfig, prefix string) error {
	namespace := strings.TrimSuffix(prefix, ".")
	if len(cfg.Subjects) == 0 || cfg.Mirror != nil || len(cfg.Sources) > 0 || cfg.SubjectTransform != nil {
		return fmt.Errorf("stream %q subject ownership is ambiguous for namespace %q", cfg.Name, namespace)
	}
	for _, subject := range cfg.Subjects {
		if !strings.HasPrefix(subject, prefix) {
			return fmt.Errorf("stream %q subject %q is outside namespace %q", cfg.Name, subject, namespace)
		}
	}
	return nil
}

// 外部管理的流可能混有其他主题，绑定整条流前须核对服务端配置。
func (c *Client) checkUnfilteredStreams(ctx context.Context, specs []JetStreamConsumer) error {
	checked := make(map[string]bool)
	namespace := strings.TrimSuffix(c.subjectPrefix, ".")
	for _, spec := range specs {
		if spec.Config.FilterSubject != "" || len(spec.Config.FilterSubjects) > 0 || checked[spec.Stream] {
			continue
		}
		stream, err := c.js.Stream(ctx, spec.Stream)
		if err != nil {
			return fmt.Errorf("natsx: inspect stream %q for namespace %q: %w", spec.Stream, namespace, err)
		}
		if err = checkStreamSubjects(stream.CachedInfo().Config, c.subjectPrefix); err != nil {
			return fmt.Errorf("natsx: %w; specify an explicit consumer filter", err)
		}
		checked[spec.Stream] = true
	}
	return nil
}
