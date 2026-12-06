package grpcserver

import (
	"net"
	"sync"
	"time"

	"google.golang.org/grpc/credentials"
)

// grpc-go 停服时先关闭监听器，再等待握手完成，最后才排空或强关已建立的连接。
// 只跟踪已接入且尚未完成 HTTP/2 握手的连接，避免慢握手阻塞整个停机流程。
type handshakeListener struct {
	net.Listener
	mu      sync.Mutex
	pending map[net.Conn]struct{}
}

type handshakeConn struct {
	net.Conn
	listener *handshakeListener
}

func (l *handshakeListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	l.mu.Lock()
	if l.pending == nil {
		l.mu.Unlock()
		_ = conn.Close()
		return nil, net.ErrClosed
	}
	// 握手超时由 grpc-go 的 ConnectionTimeout 控制，这里只跟踪停收时需要关闭的连接。
	l.pending[conn] = struct{}{}
	l.mu.Unlock()
	return &handshakeConn{Conn: conn, listener: l}, nil
}

func (l *handshakeListener) Close() error {
	err := l.Listener.Close()
	l.mu.Lock()
	pending := l.pending
	l.pending = nil
	l.mu.Unlock()
	for conn := range pending {
		_ = conn.Close()
	}
	return err
}

// grpc-go 在 HTTP/2 握手返回后清除原连接的期限，成功和失败都结束跟踪。
func (c *handshakeConn) SetDeadline(deadline time.Time) error {
	if deadline.IsZero() {
		l := c.listener
		l.mu.Lock()
		delete(l.pending, c.Conn)
		l.mu.Unlock()
	}
	return c.Conn.SetDeadline(deadline)
}

// 让 HTTP/2 直接使用原始 TCP 连接，保留 grpc-go 的读缓冲池和明文连接的 nil AuthInfo。
type plaintextCredentials struct {
	credentials.TransportCredentials
}

func (plaintextCredentials) ServerHandshake(conn net.Conn) (net.Conn, credentials.AuthInfo, error) {
	return conn.(*handshakeConn).Conn, nil, nil
}
