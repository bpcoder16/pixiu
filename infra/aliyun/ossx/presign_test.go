package ossx

import (
	"context"
	"errors"
	"net/url"
	"strconv"
	"testing"
	"testing/synctest"
	"time"

	"github.com/aliyun/alibabacloud-oss-go-sdk-v2/oss"
	"github.com/aliyun/credentials-go/credentials"
)

type presignCredential struct {
	rotatingCredential
	calls int
	read  func() error
}

func (p *presignCredential) GetCredential() (*credentials.CredentialModel, error) {
	p.calls++
	if err := p.read(); err != nil {
		return nil, err
	}
	return p.rotatingCredential.GetCredential()
}

func TestPresignAfterCredentialRefresh(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := testConfig("")
		provider := &presignCredential{read: func() error {
			time.Sleep(1500 * time.Millisecond)
			return nil
		}}
		cfg.Credential = provider
		c := newTestClient(t, cfg)
		if _, err := c.PresignGetObject(t.Context(), "", time.Second); err == nil || provider.calls != 0 {
			t.Fatalf("无效 Key 应在凭据刷新前被拒绝，调用次数 %d，错误 %v", provider.calls, err)
		}
		for i, expires := range []time.Duration{time.Second, 5 * time.Minute, 12 * time.Hour} {
			signed, err := c.PresignGetObject(t.Context(), "test.txt", expires)
			if err != nil {
				t.Fatal(err)
			}
			if provider.calls != i+1 {
				t.Fatalf("每次签名应获取一次凭据，实际累计 %d 次", provider.calls)
			}
			u, err := url.Parse(signed)
			if err != nil {
				t.Fatal("签名 URL 解析失败")
			}
			if got := u.Query().Get("x-oss-expires"); got != strconv.Itoa(int(expires/time.Second)) {
				t.Fatalf("凭据刷新后签名有效期应为 %v，实际 %s 秒", expires, got)
			}
		}
		if signed, err := c.PresignGetObject(t.Context(), "test.txt", 12*time.Hour+time.Second); err == nil || signed != "" {
			t.Fatal("STS 凭据不能签发超过 12 小时的 URL")
		}
	})
}

func TestPresignLongTermCredential(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := testConfig("")
		cfg.Credential = nil
		cfg.AccessKeyID = "test-id"
		cfg.AccessKeySecret = "test-secret"
		c := newTestClient(t, cfg)
		signed, err := c.PresignGetObject(t.Context(), "test.txt", 7*24*time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		u, err := url.Parse(signed)
		if err != nil || u.Query().Get("x-oss-expires") != "604800" {
			t.Fatal("长期凭据应能签发 7 天的 URL")
		}
	})
}

func TestPresignCredentialErrorWithContext(t *testing.T) {
	for _, want := range []error{context.Canceled, context.DeadlineExceeded} {
		t.Run(want.Error(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancelCause(t.Context())
				defer cancel(nil)
				cause := errors.New("调用方停止签名")
				refreshErr := errors.New("凭据刷新失败")
				cfg := testConfig("")
				cfg.RequestTimeout = time.Second
				cfg.Credential = &presignCredential{read: func() error {
					if want == context.Canceled {
						cancel(cause)
					} else {
						time.Sleep(2 * time.Second)
					}
					return refreshErr
				}}
				c := newTestClient(t, cfg)
				signed, err := c.PresignGetObject(ctx, "test.txt", time.Minute)
				if _, ok := errors.AsType[*oss.OperationError](err); !ok || !errors.Is(err, refreshErr) || !errors.Is(err, want) || signed != "" {
					t.Fatalf("应同时保留 SDK、凭据和上下文错误，实际 %v", err)
				}
				if want == context.Canceled && !errors.Is(err, cause) {
					t.Fatalf("缺少调用方取消原因: %v", err)
				}
			})
		})
	}
}
