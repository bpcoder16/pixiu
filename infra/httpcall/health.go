package httpcall

import (
	"context"
	"net"
	"net/http"
	"sync"
	"time"
)

// runChecks 等待本轮探测结束再处理下个时钟信号，避免同一节点的慢探测重叠。
func (c *cluster) runChecks(ctx context.Context, transport http.RoundTripper) {
	ticker := time.NewTicker(c.cfg.CheckInterval)
	defer ticker.Stop()
	checker := &http.Client{
		Transport:     transport,
		CheckRedirect: stopRedirect,
	}
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		var checks sync.WaitGroup
		for _, node := range c.nodes {
			version, down := c.excluded(node)
			if !down {
				continue
			}
			checks.Go(func() {
				probeCtx, cancel := context.WithTimeout(ctx, c.cfg.CheckTimeout)
				defer cancel()
				healthy := probeNode(probeCtx, checker, node, c.cfg.HealthPath)
				if ctx.Err() == nil {
					c.reportProbe(node, version, healthy)
				}
			})
		}
		checks.Wait()
	}
}

func probeNode(ctx context.Context, checker *http.Client, node *clusterNode, path string) bool {
	if path == "" {
		conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", node.address)
		if err != nil {
			return false
		}
		_ = conn.Close()
		return true
	}

	// 探测从主机根路径发起，不继承业务 URL 前缀、认证头或重试逻辑。
	origin := node.base.Scheme + "://" + node.base.Host
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, origin+path, nil)
	if err != nil {
		return false
	}
	resp, err := checker.Do(req)
	if err != nil {
		return false
	}
	_ = resp.Body.Close()
	return resp.StatusCode >= 200 && resp.StatusCode < 300
}
