package esx

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/bpcoder16/pixiu/logit"
)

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

func TestListSynonymsDictsTotalCount(t *testing.T) {
	for _, tc := range []struct {
		name      string
		body      string
		wantCount int
		wantErr   bool
	}{
		{
			name:      "完整清单",
			body:      `{"RequestId":"rid","Headers":{"X-Total-Count":1},"Result":[{"name":"a.txt"}]}`,
			wantCount: 1,
		},
		{
			name:      "正文未声明总数",
			body:      `{"RequestId":"rid","Result":[{"name":"a.txt"}]}`,
			wantCount: 1,
		},
		{
			name: "空清单",
			body: `{"RequestId":"rid","Headers":{"X-Total-Count":0},"Result":[]}`,
		},
		{
			name:    "正文总数大于清单",
			body:    `{"RequestId":"rid","Headers":{"X-Total-Count":2},"Result":[{"name":"a.txt"}]}`,
			wantErr: true,
		},
		{
			name:    "正文总数小于清单",
			body:    `{"RequestId":"rid","Headers":{"X-Total-Count":0},"Result":[{"name":"a.txt"}]}`,
			wantErr: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				// 同名 HTTP 响应头不应影响正文清单的校验。
				w.Header().Set("X-Total-Count", "99")
				_, _ = io.WriteString(w, tc.body)
			}))
			defer s.Close()
			c := newTestClient(t, testConfig(s.URL))
			list, err := c.ListSynonymsDicts(t.Context())
			if (err != nil) != tc.wantErr || list.RequestID != "rid" || len(list.Dicts) != tc.wantCount {
				t.Fatalf("词典清单校验结果不符合预期: %+v, %v", list, err)
			}
		})
	}
}

func TestRejectedOperationsHaveNoDuration(t *testing.T) {
	buf := captureLogs(t)
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { t.Error("rejected operation reached server") }))
	defer s.Close()
	c := newTestClient(t, testConfig(s.URL), OptLogRequests(true))
	ctx := logit.NewRequestScope(context.Background())
	if _, err := c.ListSynonymsDicts(nil); err == nil {
		t.Fatal("nil context accepted")
	}
	if _, err := c.DescribeInstance(nil); err == nil {
		t.Fatal("nil context accepted")
	}
	if _, err := c.UpdateSynonymsDicts(ctx, UpdateSynonymsDictsRequest{}); err == nil {
		t.Fatal("empty update accepted")
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	_, _ = c.DescribeInstance(cancelled)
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
