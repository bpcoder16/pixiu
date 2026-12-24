package natsx

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bpcoder16/pixiu/logit"
	"github.com/nats-io/nats.go"
)

type registrationWriteFunc func([]byte) (int, error)

func (f registrationWriteFunc) Write(p []byte) (int, error) { return f(p) }

func TestCloseDeadlineIncludesDrainErrorLog(t *testing.T) {
	c, err := New(Config{
		Name:         "drain-log",
		URLs:         []string{startServer(t)},
		DrainTimeout: 50 * time.Millisecond,
		CloseTimeout: 500 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	entered := make(chan struct{})
	logging := make(chan struct{})
	release := make(chan struct{})
	logger := logit.MustNew(logit.OptWriter(logit.NewWriter(registrationWriteFunc(func(p []byte) (int, error) {
		if strings.Contains(string(p), "close_error") {
			close(logging)
			<-release
		}
		return len(p), nil
	}))))
	previous := logit.Default()
	logit.SetDefault(logger)
	t.Cleanup(func() {
		close(release)
		_ = c.Close()
		<-c.closedEvent
		logit.SetDefault(previous)
		_ = logit.Close(logger)
	})
	// 原生订阅直到连接 Drain 时才排空，阻塞它以触发真实的 SDK 排空超时。
	if _, err := c.Conn().Subscribe("blocked", func(*nats.Msg) {
		close(entered)
		<-release
	}); err != nil {
		t.Fatal(err)
	}
	if err := c.Publish(context.Background(), "blocked", nil); err != nil {
		t.Fatal(err)
	}
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("原生订阅未收到消息")
	}
	closed := make(chan error, 1)
	go func() { closed <- c.Close() }()
	select {
	case <-logging:
	case <-time.After(time.Second):
		t.Fatal("未触发排空错误日志")
	}
	select {
	case err := <-closed:
		if !errors.Is(err, ErrCloseTimeout) {
			t.Fatalf("排空错误日志仍阻塞时 Close = %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("排空错误日志阻塞了整体超时返回")
	}
}

func TestCloseDuringBlockedConsumerStop(t *testing.T) {
	for _, mode := range []string{"direct", "during-stop", "after-cancel"} {
		t.Run(mode, func(t *testing.T) {
			timeout := 50 * time.Millisecond
			if mode == "after-cancel" {
				timeout = 5 * time.Second // 显式取消后不应等到关闭期限。
			}
			c, err := New(Config{
				Name:         "blocked-stop",
				URLs:         []string{startServer(t)},
				CloseTimeout: timeout,
			})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = c.Close() })

			// 模拟消费句柄仍在登记，直到 Close 返回才允许停收继续。
			c.consumerMu.Lock()
			unlock := sync.OnceFunc(c.consumerMu.Unlock)
			defer unlock()
			if mode != "direct" {
				go c.StopConsumers()
				deadline := time.After(time.Second)
				for !c.closing.Load() {
					select {
					case <-deadline:
						t.Fatal("未进入消费停收")
					case <-time.After(time.Millisecond):
					}
				}
			}
			if mode == "after-cancel" {
				c.CancelConsumers()
			}
			started := time.Now()
			closed := make(chan error, 1)
			go func() { closed <- c.Close() }()
			select {
			case err := <-closed:
				if !errors.Is(err, ErrCloseTimeout) || !c.Conn().IsClosed() {
					t.Fatalf("未按预期强制关闭连接: %v", err)
				}
				if mode != "after-cancel" && time.Since(started) < timeout {
					t.Fatal("未到关闭期限就强制关闭连接")
				}
			case <-time.After(time.Second):
				t.Fatal("Close 被消费停收阻塞")
			}

			select {
			case <-c.consumersDone:
				t.Fatal("登记尚未结束就报告消费排空")
			default:
			}
			unlock()
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			if err := c.WaitConsumers(ctx); err != nil {
				t.Fatalf("释放登记锁后未完成排空: %v", err)
			}
		})
	}
}

func TestWaitConsumersIncludesRegistrationLogging(t *testing.T) {
	for _, tc := range []struct {
		name    string
		subject string
		wantErr error
	}{
		{
			name:    "成功",
			subject: "work",
		},
		{
			name:    "订阅失败",
			subject: "bad subject",
			wantErr: nats.ErrBadSubject,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, err := New(Config{
				Name: "registration-log",
				URLs: []string{startServer(t)},
			})
			if err != nil {
				t.Fatal(err)
			}
			entered, release := make(chan struct{}), make(chan struct{})
			unblock := sync.OnceFunc(func() { close(release) })
			logger := logit.MustNew(logit.OptWriter(logit.NewWriter(registrationWriteFunc(func(p []byte) (int, error) {
				if strings.Contains(string(p), "coreSubscribe") {
					close(entered)
					<-release
				}
				return len(p), nil
			}))))
			previous := logit.Default()
			logit.SetDefault(logger)
			t.Cleanup(func() {
				unblock()
				_ = c.Close()
				logit.SetDefault(previous)
				_ = logit.Close(logger)
			})
			registered := make(chan error, 1)
			go func() {
				registered <- c.RegisterCoreConsumers(context.Background(), DefaultCoreConsumer("work", tc.subject, func(context.Context, *nats.Msg) error { return nil }))
			}()
			select {
			case <-entered:
			case <-time.After(time.Second):
				t.Fatal("注册日志未开始")
			}
			stopped := make(chan struct{})
			go func() {
				c.StopConsumers()
				close(stopped)
			}()
			select {
			case <-stopped:
			case <-time.After(time.Second):
				t.Fatal("慢注册日志阻塞了停收")
			}
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
			defer cancel()
			if err := c.WaitConsumers(ctx); !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("注册日志未结束时 WaitConsumers = %v，期望超时", err)
			}
			c.CancelConsumers()
			ctx, cancelAfter := context.WithTimeout(context.Background(), 30*time.Millisecond)
			defer cancelAfter()
			if err := c.WaitConsumers(ctx); !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("取消后仍须等待注册日志结束: %v", err)
			}
			unblock()
			select {
			case err := <-registered:
				if !errors.Is(err, tc.wantErr) {
					t.Errorf("注册错误 = %v，期望 %v", err, tc.wantErr)
				}
			case <-time.After(time.Second):
				t.Fatal("释放日志后注册未返回")
			}
			ctx, done := context.WithTimeout(context.Background(), time.Second)
			defer done()
			if err := c.WaitConsumers(ctx); err != nil {
				t.Fatal("日志结束后未完成排空", err)
			}
		})
	}
}
