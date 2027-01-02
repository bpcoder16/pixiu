package natsx

import (
	"bytes"
	"context"
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/bpcoder16/pixiu/logit"
	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

func TestDisconnectLogAfterConsumerDrain(t *testing.T) {
	// 等 SDK 完成重连回调后再主动关闭，避免断连回调还在排队时就进入连接关闭阶段。
	reconnected := make(chan struct{}, 1)
	var buf bytes.Buffer
	writer := registrationWriteFunc(func(p []byte) (int, error) {
		if bytes.Contains(p, []byte(`"nats_event":"reconnected"`)) {
			reconnected <- struct{}{}
		}
		return buf.Write(p)
	})
	logger := logit.MustNew(logit.OptEncoder(logit.DefaultJSONEncoder), logit.OptWriter(logit.NewWriter(writer)))
	old := logit.Default()
	logit.SetDefault(logger)
	t.Cleanup(func() {
		logit.SetDefault(old)
		_ = logit.Close(logger)
	})
	c := registrationClient(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	c.StopConsumers()
	if err := c.WaitConsumers(ctx); err != nil {
		t.Fatal(err)
	}
	if err := c.Conn().ForceReconnect(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-reconnected:
	case <-ctx.Done():
		t.Fatal("停收后未收到重连日志")
	}
	if _, err := c.Conn().Subscribe("ping", func(msg *nats.Msg) {
		_ = msg.Respond([]byte("pong"))
	}); err != nil {
		t.Fatal(err)
	}
	if err := c.Publish(ctx, "events", nil); err != nil {
		t.Fatal(err)
	}
	if reply, err := c.Request(ctx, "ping", nil); err != nil || string(reply.Data) != "pong" {
		t.Fatalf("重连后请求失败: %v, %v", reply, err)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	var warnings int
	for _, record := range readLogs(t, &buf) {
		if record["nats_event"] == "disconnected" && record["level"] == "WARN" {
			warnings++
		}
	}
	if warnings != 1 {
		t.Fatalf("停收后重连应告警一次，主动关闭不应再告警，实际 %d 次", warnings)
	}
}

func TestDisconnectLogDuringClose(t *testing.T) {
	buf := captureLogs(t)
	c := registrationClient(t)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	if err := c.RegisterStreams(ctx, jetstream.StreamConfig{
		Name:     "NOACK",
		Subjects: []string{"noack"},
		Storage:  jetstream.MemoryStorage,
		NoAck:    true,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.PublishJetStreamAsync(ctx, "noack", nil, "event"); err != nil {
		t.Fatal(err)
	}
	// 保留一个在途回调，依次让 Close 停在消费排空和等待 PubAck 两个阶段。
	c.coreHandlers.Add(1)
	finish := sync.OnceFunc(c.coreHandlers.Done)
	defer finish()
	defer c.JetStream().CleanupPublisher()
	closed := make(chan error, 1)
	go func() { closed <- c.Close() }()
	for !c.closing.Load() {
		select {
		case <-ctx.Done():
			t.Fatal("Close 未开始停收")
		case <-time.After(time.Millisecond):
		}
	}
	// 直接触发已安装的回调，真实断连会同时清空 SDK 的待确认集合。
	c.nc.Opts.DisconnectedErrCB(c.nc, errors.New("draining"))
	finish()
	for !c.publishClosed.Load() {
		select {
		case <-ctx.Done():
			t.Fatal("Close 未进入等待 PubAck 阶段")
		case <-time.After(time.Millisecond):
		}
	}
	c.nc.Opts.DisconnectedErrCB(c.nc, errors.New("pending"))
	c.JetStream().CleanupPublisher()
	if err := <-closed; err != nil {
		t.Fatal(err)
	}
	var warnings []any
	for _, record := range readLogs(t, buf) {
		if record["nats_event"] == "disconnected" {
			warnings = append(warnings, record["err"])
		}
	}
	if len(warnings) != 2 || warnings[0] != "draining" || warnings[1] != "pending" {
		t.Fatalf("等待消费与异步确认时均应记录断连，主动关闭不应告警: %v", warnings)
	}
}

func TestJetStreamResumesConsumptionAndAckAfterServerRestart(t *testing.T) {
	for _, mode := range []string{"idle", "inflight"} {
		t.Run(mode, func(t *testing.T) {
			captureLogs(t)
			opts := &server.Options{
				Host:      "127.0.0.1",
				Port:      -1,
				JetStream: true,
				StoreDir:  t.TempDir(),
				NoLog:     true,
				NoSigs:    true,
			}
			s := startServerWithOptions(t, opts)
			port := s.Addr().(*net.TCPAddr).Port
			c, err := New(Config{
				Name: "restart",
				URLs: []string{s.ClientURL()},
			}, nats.ReconnectWait(20*time.Millisecond), nats.ReconnectJitter(0, 0))
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			if err := c.RegisterStreams(ctx, jetstream.StreamConfig{
				Name:     "RESTART",
				Subjects: []string{"restart"},
				Storage:  jetstream.FileStorage,
			}); err != nil {
				t.Fatal(err)
			}
			type delivery struct {
				body string
				ctx  context.Context
			}
			received := make(chan delivery, 8)
			release := make(chan struct{})
			unblock := sync.OnceFunc(func() { close(release) })
			defer unblock()
			spec := DefaultJetStreamConsumer("RESTART", "worker", func(ctx context.Context, msg jetstream.Msg) error {
				body := string(msg.Data())
				select {
				case received <- delivery{body: body, ctx: ctx}:
				case <-ctx.Done():
					return ctx.Err()
				}
				if body == "inflight" {
					select {
					case <-release:
					case <-ctx.Done():
						return ctx.Err()
					}
				}
				return nil
			})
			if err := c.RegisterJetStreamConsumers(ctx, spec); err != nil {
				t.Fatal(err)
			}
			consumer, err := c.JetStream().Consumer(ctx, "RESTART", "worker")
			if err != nil {
				t.Fatal(err)
			}
			publish := func(body string) uint64 {
				t.Helper()
				ack, err := c.PublishJetStream(ctx, "restart", []byte(body), body)
				if err != nil {
					t.Fatal(err)
				}
				return ack.Sequence
			}
			waitMessage := func(want string) context.Context {
				t.Helper()
				select {
				case got := <-received:
					if got.body != want || got.ctx.Err() != nil {
						t.Fatalf("消息或生命周期错误: got=%q want=%q err=%v", got.body, want, got.ctx.Err())
					}
					return got.ctx
				case <-ctx.Done():
					t.Fatalf("未收到消息 %q", want)
					return nil
				}
			}
			waitAck := func(sequence uint64) {
				t.Helper()
				for {
					info, err := consumer.Info(ctx)
					if err != nil {
						t.Fatal(err)
					}
					// 检查服务端确认进度，不能把 handler 已执行当成 ACK 已送达。
					if info.AckFloor.Stream >= sequence && info.NumAckPending == 0 && info.NumPending == 0 {
						return
					}
					select {
					case <-ctx.Done():
						t.Fatalf("服务端未收到 ACK: %+v", info)
					case <-time.After(5 * time.Millisecond):
					}
				}
			}
			first := publish("before")
			waitMessage("before")
			waitAck(first)
			var inflight context.Context
			var inflightSequence uint64
			if mode == "inflight" {
				inflightSequence = publish("inflight")
				inflight = waitMessage("inflight")
			}
			states := c.Conn().StatusChanged(nats.RECONNECTING, nats.CONNECTED)
			defer c.Conn().RemoveStatusListener(states)
			waitState := func(want nats.Status) {
				t.Helper()
				select {
				case got := <-states:
					if got != want {
						t.Fatalf("连接状态错误: got=%v want=%v", got, want)
					}
				case <-ctx.Done():
					t.Fatalf("未收到连接状态 %v", want)
				}
			}
			s.Shutdown()
			s.WaitForShutdown()
			waitState(nats.RECONNECTING)
			if inflight != nil && inflight.Err() != nil {
				t.Fatal("临时断连取消了在途 handler")
			}
			// 在同一端口和存储目录重启真实 Server，复用已有 Durable，不重新注册消费。
			restartOpts := *opts
			restartOpts.Port = port
			startServerWithOptions(t, &restartOpts)
			waitState(nats.CONNECTED)
			unblock()
			if inflight != nil {
				waitAck(inflightSequence)
			}
			last := publish("after")
			waitMessage("after")
			waitAck(last)
			if err := c.Close(); err != nil {
				t.Fatalf("重连后关闭失败: %v", err)
			}
		})
	}
}

func TestCloseAfterCoreConnectionPermanentlyClosed(t *testing.T) {
	for _, mode := range []string{"idle", "inflight", "timeout"} {
		t.Run(mode, func(t *testing.T) {
			s := startServerWithOptions(t, &server.Options{
				Host:   "127.0.0.1",
				Port:   -1,
				NoLog:  true,
				NoSigs: true,
			})
			closeTimeout := time.Second
			if mode == "timeout" {
				closeTimeout = 100 * time.Millisecond
			}
			c, err := New(Config{
				Name:         "permanent-close",
				URLs:         []string{s.ClientURL()},
				CloseTimeout: closeTimeout,
			}, nats.NoReconnect())
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			entered := make(chan context.Context, 1)
			release := make(chan struct{}, 1)
			defer close(release)
			finished := make(chan struct{})
			if err := c.RegisterCoreConsumers(context.Background(), CoreConsumer{
				Name:    "worker",
				Subject: "work",
				Handler: func(ctx context.Context, _ *nats.Msg) error {
					entered <- ctx
					// 模拟取消后仍需要完成收尾的业务。
					<-release
					close(finished)
					return nil
				},
			}); err != nil {
				t.Fatal(err)
			}
			var handlerCtx context.Context
			if mode != "idle" {
				if err := c.Publish(context.Background(), "work", nil); err != nil {
					t.Fatal(err)
				}
				select {
				case handlerCtx = <-entered:
				case <-time.After(time.Second):
					t.Fatal("回调未开始")
				}
			}
			// 从服务端断开，不能用调用方主动关闭原生连接代替该故障路径。
			s.Shutdown()
			s.WaitForShutdown()
			select {
			case <-c.closedEvent:
			case <-time.After(time.Second):
				t.Fatal("连接未永久关闭")
			}
			if handlerCtx != nil && !errors.Is(handlerCtx.Err(), context.Canceled) {
				t.Fatal("永久关闭未取消在途消息 context")
			}
			closed := make(chan error, 1)
			go func() { closed <- c.Close() }()
			if mode == "inflight" {
				select {
				case err := <-closed:
					t.Fatalf("在途回调未结束就返回: %v", err)
				case <-time.After(50 * time.Millisecond):
				}
				release <- struct{}{}
			}
			select {
			case err := <-closed:
				if mode == "timeout" {
					if !errors.Is(err, ErrCloseTimeout) {
						t.Fatalf("在途回调未结束时应返回关闭超时: %v", err)
					}
					release <- struct{}{}
				} else if err != nil {
					t.Fatalf("连接已关闭且回调已结束，不应误报超时: %v", err)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("Close 未结束")
			}
			if mode != "idle" {
				select {
				case <-finished:
				case <-time.After(time.Second):
					t.Fatal("回调未收尾")
				}
			}
		})
	}
}
