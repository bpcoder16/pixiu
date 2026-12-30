package esx

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/bpcoder16/pixiu/logit"
)

func TestListSynonymsDictsTotalCount(t *testing.T) {
	for _, tc := range []struct {
		headers string
		wantErr bool
	}{
		{`{}`, false},
		{`{"X-Total-Count":1}`, false},
		{`{"X-Total-Count":0}`, true},
		{`{"X-Total-Count":2}`, true},
	} {
		t.Run(tc.headers, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				// HTTP 响应头与正文同名，但不参与清单校验。
				w.Header().Set("X-Total-Count", "99")
				_, _ = io.WriteString(w, `{"RequestId":"rid","Headers":`+tc.headers+`,"Result":[{"name":"a.txt"}]}`)
			}))
			defer server.Close()
			c := newTestClient(t, testConfig(server.URL))
			list, err := c.ListSynonymsDicts(t.Context())
			if tc.wantErr {
				if err == nil || len(list.Dicts) != 0 {
					t.Fatalf("数量不符时不应交付清单: %+v, %v", list, err)
				}
			} else if err != nil || len(list.Dicts) != 1 {
				t.Fatalf("完整清单查询失败: %+v, %v", list, err)
			}
		})
	}
}

func TestEmptyAndMalformedInventory(t *testing.T) {
	for _, body := range []string{
		`{"RequestId":"rid","Result":[]}`,
		`{"RequestId":"rid"}`,
		`{"RequestId":"rid","Result":[null]}`,
		`{"RequestId":"rid","Result":[{}]}`,
		`{"Result":[]}`,
		`broken-json`,
	} {
		t.Run(body, func(t *testing.T) {
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, body)
			}))
			defer s.Close()
			c := newTestClient(t, testConfig(s.URL))
			list, err := c.ListSynonymsDicts(context.Background())
			if body == `{"RequestId":"rid","Result":[]}` {
				if err != nil || len(list.Dicts) != 0 {
					t.Fatalf("empty inventory: %+v %v", list, err)
				}
			} else if err == nil {
				t.Fatal("incomplete response accepted")
			}
			if strings.Contains(body, "[null]") || strings.Contains(body, "[{}]") || body == "broken-json" {
				_, err := c.UpdateSynonymsDicts(context.Background(), UpdateSynonymsDictsRequest{
					ClientToken: "token",
					Dicts:       []SynonymsDict{KeepSynonymsDict("ok.txt")},
				})
				if err == nil {
					t.Fatal("incomplete update accepted")
				}
			}
		})
	}
}

func TestRejectedOperationsHaveNoDuration(t *testing.T) {
	buf := captureLogs(t)
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { t.Error("rejected operation reached server") }))
	defer s.Close()
	c := newTestClient(t, testConfig(s.URL), OptLogRequests(true))
	ctx := logit.WithStart(context.Background())
	if _, err := c.ListSynonymsDicts(nil); err == nil {
		t.Fatal("nil context accepted")
	}
	if _, err := c.DescribeInstance(nil); err == nil {
		t.Fatal("nil context accepted")
	}
	if _, err := c.UpdateSynonymsDicts(ctx, UpdateSynonymsDictsRequest{}); err == nil {
		t.Fatal("empty update accepted")
	}
	cancelled, cancel := context.WithCancelCause(ctx)
	cause := errors.New("请求已撤销")
	cancel(cause)
	if _, err := c.DescribeInstance(cancelled); !errors.Is(err, context.Canceled) || !errors.Is(err, cause) {
		t.Fatalf("调用前取消应保留两种原因: %v", err)
	}
	_ = c.Close()
	_, _ = c.DescribeInstance(ctx)
	if buf.Len() != 0 {
		t.Fatalf("rejected operation logged: %s", buf.String())
	}
	logit.InfoDuration(ctx, "done")
	if strings.Contains(buf.String(), "AliyunES_search_") {
		t.Fatalf("rejected operation recorded duration: %s", buf.String())
	}
}
