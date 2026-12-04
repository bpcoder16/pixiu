package httpcall

import (
	"errors"
	"strings"

	"github.com/bpcoder16/pixiu/infra/internal/named"
)

var namedClients = named.New[*Client]("httpcall")

// NewNamed 在启动阶段按名称登记客户端。名称不能为空或重复。配置错误会返回 error，调用方回调的 panic 原样传播。
// 调用方须串行完成所有登记，再启动业务请求。
func NewNamed(name string, opts ...Option) (*Client, error) {
	return namedClients.Create(name, func() (*Client, error) {
		return newManagedClient(name, opts)
	})
}

// NewDefault 同时登记命名客户端和默认引用。配置错误与 NewNamed 相同，登记失败不会占用默认位置。
func NewDefault(name string, opts ...Option) (*Client, error) {
	return namedClients.CreateDefault(name, func() (*Client, error) {
		return newManagedClient(name, opts)
	})
}

func newManagedClient(name string, opts []Option) (*Client, error) {
	if strings.TrimSpace(name) == "" {
		return nil, errors.New("httpcall: empty name")
	}
	return New(name, opts...)
}

// Named 借用已登记的客户端。名称不存在或 CloseAll 开始后调用会 panic。
func Named(name string) *Client {
	return namedClients.MustGet(name)
}

// Default 借用 NewDefault 登记的同一实例。未登记或 CloseAll 开始后调用会 panic。
func Default() *Client {
	return namedClients.MustDefault()
}

// CloseAll 在业务请求排空后关闭所有托管客户端，可重复调用。
// 由 New 创建的独立客户端仍由创建者关闭。
func CloseAll() error {
	return namedClients.CloseAll()
}
