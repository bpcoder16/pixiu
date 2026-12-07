package httpcall_test

import (
	"context"
	"errors"
	"net/http"
	"runtime"
	"sync"
	"testing"
	"testing/synctest"
	"time"
	"weak"

	"github.com/bpcoder16/pixiu/infra/httpcall"
	"github.com/bpcoder16/pixiu/logit"
	"github.com/go-resty/resty/v2"
)

func TestClusterLogIgnoresInheritedRoute(t *testing.T) {
	buf := captureLogs(t)
	client := newTestClient(t, "orders", httpcall.OptCluster(httpcall.ClusterConfig{
		BaseURLs: []string{"https://orders.test"},
	}), httpcall.OptResty(func(r *resty.Client) {
		r.SetTransport(roundTripFunc(func(req *http.Request) (*http.Response, error) {
			return response(req, http.StatusOK), nil
		}))
	}))
	defer client.Close()
	parent := client.Request(t.Context())
	if _, err := parent.Get("/parent"); err != nil {
		t.Fatal(err)
	}
	// 分别覆盖路由校验失败和 Resty 在前置回调之前拒绝请求。
	if _, err := client.Request(parent.Context()).Get("https://other.test/child"); err == nil {
		t.Fatal("集群不应接受绝对路径")
	}
	if _, err := client.Request(parent.Context()).SetFileReader("file", "x", http.NoBody).Get("/child"); err == nil {
		t.Fatal("不应接受 multipart GET")
	}
	logs := records(t, buf)
	if len(logs) != 3 {
		t.Fatalf("期望每次请求各记录一条日志: %v", logs)
	}
	for _, record := range logs[1:] {
		if nodes, _ := downstreamDetails(t, record)["attempted_nodes"].([]any); len(nodes) != 0 {
			t.Fatalf("未选址的请求继承了父请求节点: %v", nodes)
		}
	}
}

func TestClusterRouteWithDerivedContext(t *testing.T) {
	type orderKey struct{}
	client := newTestClient(t, "orders", httpcall.OptCluster(httpcall.ClusterConfig{
		BaseURLs: []string{"https://orders.test"},
	}), httpcall.OptResty(func(r *resty.Client) {
		r.OnBeforeRequest(func(_ *resty.Client, req *resty.Request) error {
			req.SetContext(context.WithValue(req.Context(), orderKey{}, "123"))
			return nil
		})
		r.SetTransport(roundTripFunc(func(req *http.Request) (*http.Response, error) {
			if req.URL.Host != "orders.test" || req.Context().Value(orderKey{}) != "123" {
				t.Fatalf("选址错误或派生字段丢失: %v", req.URL)
			}
			return response(req, http.StatusOK), nil
		}))
	}))
	defer client.Close()
	if _, err := client.Request(t.Context()).Get("/items"); err != nil {
		t.Fatal(err)
	}
}

func TestRequestContextDoesNotRetainCompletedRequest(t *testing.T) {
	client := newTestClient(t, "inventory",
		httpcall.OptLogRequests(false),
		httpcall.OptResty(func(r *resty.Client) {
			r.SetTimeout(0)
			r.SetTransport(roundTripFunc(func(req *http.Request) (*http.Response, error) {
				return response(req, http.StatusOK), nil
			}))
		}),
	)
	ctx, request := func() (context.Context, weak.Pointer[resty.Request]) {
		req := client.Request(context.Background()).SetBody(make([]byte, 1<<20))
		if _, err := req.Post("https://example.test/items"); err != nil {
			t.Fatal(err)
		}
		return req.Context(), weak.Make(req)
	}()
	// 模拟业务继续保留请求 context；计时状态不能因此保留整个请求及其 body。
	defer runtime.KeepAlive(ctx)
	for range 5 {
		runtime.GC()
		if request.Value() == nil {
			return
		}
	}
	t.Fatal("请求已完成且业务仅保留 context，但 Request 仍无法回收")
}

func TestRequestDurationIsolatedAcrossRequests(t *testing.T) {
	for _, outcome := range []string{"success", "error", "panic", "retry", "muted"} {
		t.Run(outcome, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				buf := captureLogs(t)
				failure := errors.New("request failed")
				attempts := 0
				var cluster httpcall.Option
				baseURL := "https://example.test"
				if outcome == "retry" {
					cluster = httpcall.OptCluster(httpcall.ClusterConfig{
						BaseURLs: []string{"https://one.test", "https://two.test"},
					})
					baseURL = ""
				}
				client := newTestClient(t, "inventory",
					cluster,
					httpcall.OptLogRequests(outcome != "muted"),
					httpcall.OptResty(func(r *resty.Client) {
						// 传输器 panic 时标准库不会正常收尾超时 goroutine，隔离该机制。
						r.SetTimeout(0)
						r.SetTransport(roundTripFunc(func(req *http.Request) (*http.Response, error) {
							time.Sleep(5 * time.Millisecond)
							attempts++
							if req.URL.Path == "/first" {
								if outcome == "panic" {
									panic(failure)
								}
								if outcome == "retry" && attempts == 1 {
									return response(req, http.StatusServiceUnavailable), nil
								}
								if outcome == "error" {
									return nil, failure
								}
							}
							return response(req, http.StatusOK), nil
						}))
					}),
				)
				defer client.Close()
				ctx := logit.NewRequestScope(context.Background())
				req := client.Request(ctx)
				var recovered any
				var err error
				func() {
					defer func() { recovered = recover() }()
					_, err = req.Get(baseURL + "/first")
				}()
				if outcome == "panic" {
					if recovered != failure {
						t.Fatalf("panic 未保留: %v", recovered)
					}
				} else if recovered != nil || (outcome == "error") != (err != nil) ||
					err != nil && !errors.Is(err, failure) {
					t.Fatalf("调用结果不正确: err=%v panic=%v", err, recovered)
				}

				// 复用业务 context，每次执行使用新 Request；创建后的空闲时间不计入耗时。
				second := client.Request(ctx)
				time.Sleep(time.Second)
				if _, err := second.Get(baseURL + "/second"); err != nil {
					t.Fatal(err)
				}
				logit.InfoDuration(ctx, "request done")
				logs := records(t, buf)
				firstDuration := float64(5)
				firstAttempts := 1
				if outcome == "retry" {
					firstDuration = 10
					firstAttempts = 2
				}
				if req.Attempt != firstAttempts || second.Attempt != 1 {
					t.Fatalf("新请求尝试次数不正确: first=%d second=%d", req.Attempt, second.Attempt)
				}
				if outcome == "muted" {
					if len(logs) != 1 {
						t.Fatalf("关闭日志后仍输出请求结果: %v", logs)
					}
				} else if len(logs) != 3 ||
					logs[0][logit.DownstreamDurationMSKey] != firstDuration ||
					logs[1][logit.DownstreamDurationMSKey] != float64(5) {
					t.Fatalf("两次执行应独立计时: %v", logs)
				}
				if outcome != "muted" && (downstreamDetails(t, logs[0])["attempt"] != float64(firstAttempts) ||
					downstreamDetails(t, logs[1])["attempt"] != float64(1)) {
					t.Fatalf("结果日志尝试次数不正确: %v", logs)
				}
				summary := logs[len(logs)-1]
				if summary["HttpCall_inventory_1_duration_ms"] != firstDuration ||
					summary["HttpCall_inventory_2_duration_ms"] != float64(5) {
					t.Fatalf("耗时汇总不正确: %v", summary)
				}
			})
		})
	}
}

func TestRequestDurationExcludesCurlPreparation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		buf := captureLogs(t)
		attempts := 0
		client := newTestClient(t, "inventory", httpcall.OptCluster(httpcall.ClusterConfig{
			BaseURLs: []string{"https://one.test", "https://two.test"},
		}), httpcall.OptResty(func(r *resty.Client) {
			r.OnBeforeRequest(func(*resty.Client, *resty.Request) error {
				time.Sleep(20 * time.Millisecond)
				return nil
			})
			r.SetTransport(roundTripFunc(func(req *http.Request) (*http.Response, error) {
				time.Sleep(5 * time.Millisecond)
				attempts++
				if attempts == 1 {
					return response(req, http.StatusServiceUnavailable), nil
				}
				return response(req, http.StatusOK), nil
			}))
		}))
		defer client.Close()
		ctx := logit.NewRequestScope(context.Background())
		req := client.Request(ctx).SetDebug(true).EnableGenerateCurlOnDebug()
		req.Method = http.MethodGet
		req.URL = "/items"
		if req.GenerateCurlCommand() == "" {
			t.Fatal("未生成 curl 命令")
		}
		time.Sleep(time.Second)
		if _, err := req.Send(); err != nil {
			t.Fatal(err)
		}
		logit.InfoDuration(ctx, "request done")
		logs := records(t, buf)
		// 两个节点的前置回调与传输各 25ms，立即切换，curl 预处理不计入。
		if attempts != 2 || len(logs) != 2 ||
			logs[0][logit.DownstreamDurationMSKey] != float64(50) ||
			logs[1]["HttpCall_inventory_1_duration_ms"] != float64(50) {
			t.Fatalf("耗时应只包含实际执行及重试: attempts=%d logs=%v", attempts, logs)
		}
	})
}

func TestRequestDurationIsolatedFromInheritedContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		buf := captureLogs(t)
		child := newTestClient(t, "child", httpcall.OptResty(func(r *resty.Client) {
			r.SetTransport(roundTripFunc(func(req *http.Request) (*http.Response, error) {
				time.Sleep(5 * time.Millisecond)
				return response(req, http.StatusOK), nil
			}))
		}))
		parent := newTestClient(t, "parent", httpcall.OptResty(func(r *resty.Client) {
			r.SetTransport(roundTripFunc(func(req *http.Request) (*http.Response, error) {
				time.Sleep(30 * time.Millisecond)
				var wg sync.WaitGroup
				for range 2 {
					wg.Go(func() {
						if _, err := child.Request(req.Context()).Get("https://example.test/child"); err != nil {
							t.Error(err)
						}
					})
				}
				wg.Wait()
				// 未进入前置回调的无效请求也不能误用父请求起点。
				_, err := child.Request(req.Context()).
					SetFileReader("file", "x.txt", http.NoBody).
					Get("https://example.test/invalid")
				if err == nil {
					t.Error("multipart GET 应为无效请求")
				}
				return response(req, http.StatusOK), nil
			}))
		}))
		req := parent.Request(logit.NewRequestScope(context.Background()))
		if _, err := req.Get("https://example.test/parent"); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Second)
		if _, err := child.Request(req.Context()).Get("https://example.test/later"); err != nil {
			t.Fatal(err)
		}
		logs := records(t, buf)
		if len(logs) != 5 {
			t.Fatalf("每次调用应恰有一条日志: %v", logs)
		}
		for i, want := range []float64{5, 5, 0, 35, 5} {
			if logs[i][logit.DownstreamDurationMSKey] != want {
				t.Errorf("第 %d 次调用耗时=%v, want %v", i, logs[i][logit.DownstreamDurationMSKey], want)
			}
		}
	})
}

func TestBeforeRequestDurationIncludesCallbacks(t *testing.T) {
	for _, outcome := range []string{"success", "error", "panic"} {
		t.Run(outcome, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				buf := captureLogs(t)
				failure := errors.New("prepare failed")
				client := newTestClient(t, "inventory", httpcall.OptResty(func(r *resty.Client) {
					r.OnBeforeRequest(func(*resty.Client, *resty.Request) error {
						time.Sleep(20 * time.Millisecond)
						switch outcome {
						case "error":
							return failure
						case "panic":
							panic(failure)
						}
						return nil
					})
					r.SetTransport(roundTripFunc(func(req *http.Request) (*http.Response, error) {
						time.Sleep(5 * time.Millisecond)
						return response(req, http.StatusOK), nil
					}))
				}))
				ctx := logit.NewRequestScope(context.Background())
				var recovered any
				var err error
				func() {
					defer func() { recovered = recover() }()
					_, err = client.Request(ctx).Get("https://example.test/items")
				}()
				if outcome == "panic" {
					if recovered != failure {
						t.Fatalf("前置回调 panic 未保留: %v", recovered)
					}
				} else if recovered != nil || (outcome == "error") != (err != nil) ||
					err != nil && !errors.Is(err, failure) {
					t.Fatalf("前置回调结果不正确: err=%v panic=%v", err, recovered)
				}
				want := float64(20)
				if outcome == "success" {
					want = 25
				}
				logit.InfoDuration(ctx, "request done")
				logs := records(t, buf)
				if len(logs) != 2 || logs[0][logit.DownstreamDurationMSKey] != want ||
					logs[1]["HttpCall_inventory_1_duration_ms"] != want {
					t.Fatalf("结果日志和耗时汇总应包含前置回调: %v", logs)
				}
			})
		})
	}
}

func TestClusterRetryWithDerivedContext(t *testing.T) {
	type attemptKey struct{}
	synctest.Test(t, func(t *testing.T) {
		buf := captureLogs(t)
		ctx := logit.NewRequestScope(t.Context())
		client := newTestClient(t, "orders", httpcall.OptCluster(httpcall.ClusterConfig{
			BaseURLs: []string{"https://one.test", "https://two.test"},
		}), httpcall.OptResty(func(r *resty.Client) {
			r.OnBeforeRequest(func(_ *resty.Client, req *resty.Request) error {
				time.Sleep(5 * time.Millisecond)
				req.SetContext(context.WithValue(req.Context(), attemptKey{}, req.Attempt))
				return nil
			})
			r.SetTransport(roundTripFunc(func(req *http.Request) (*http.Response, error) {
				attempt := req.Context().Value(attemptKey{})
				if req.URL.Host == "one.test" && attempt == 1 {
					return response(req, 503), nil
				}
				if req.URL.Host != "two.test" || attempt != 2 {
					t.Fatalf("重试节点或派生字段错误: host=%s attempt=%v", req.URL.Host, attempt)
				}
				return response(req, 200), nil
			}))
		}))
		defer client.Close()
		resp, err := client.Request(ctx).Get("/items")
		if err != nil || resp.StatusCode() != 200 {
			t.Fatalf("派生 context 后应切换节点: resp=%v err=%v", resp, err)
		}
		logit.InfoDuration(ctx, "done")
		logs := records(t, buf)
		if logs[len(logs)-1]["HttpCall_orders_1_duration_ms"] != float64(10) {
			t.Fatalf("耗时应覆盖两次回调且不含额外退避: %v", logs)
		}
	})
}
