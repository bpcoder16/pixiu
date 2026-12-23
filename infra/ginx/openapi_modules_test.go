//go:build with_openapi

package ginx

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/swaggo/swag"
)

func TestRegisterOpenAPIModules(t *testing.T) {
	isolatedOpenAPI(t, func() {
		output := captureAccessLogs(t)
		var observations int
		router, err := New(Config{
			RequireLogID:    true,
			LogRequestInfo:  true,
			LogResponseInfo: true,
			Observe: func(context.Context, RequestResult) {
				observations++
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		modules := []OpenAPIModule{{Name: "app", Title: "App"}, {Name: "admin", Title: "Admin <&>"}}
		const app = `{"swagger":"2.0","info":{"title":"App","version":"1"},"paths":{}}`
		const admin = `{"swagger":"2.0","info":{"title":"Admin","version":"1"},"paths":{}}`
		swag.Register("app", &swag.Spec{SwaggerTemplate: app})
		if err := RegisterOpenAPI(&router.RouterGroup, modules...); err == nil || !strings.Contains(err.Error(), "admin") {
			t.Fatalf("应指出缺失的模块文档: %v", err)
		}
		if len(router.Routes()) != 0 {
			t.Fatal("后续模块失败时不应留下部分路由")
		}
		swag.Register("admin", &swag.Spec{SwaggerTemplate: admin})
		group := &router.RouterGroup
		handler := func(c *gin.Context) { c.Status(http.StatusNoContent) }
		router.POST("/docs", handler)
		RegisterIgnoredRoute(group, http.MethodGet, "/docs/probe", handler)
		for _, prefix := range []string{"", "/internal"} {
			if err := RegisterOpenAPI(router.Group(prefix), modules...); err != nil {
				t.Fatal(err)
			}
			for _, tc := range []struct{ path, contains string }{
				{"/openapi/app.json", app},
				{"/openapi/admin.json", admin},
				{"/docs", `data-document-url="` + prefix + `/openapi/app.json"`},
				{"/docs/app", `data-document-url="` + prefix + `/openapi/app.json"`},
				{"/docs/admin", `data-document-url="` + prefix + `/openapi/admin.json"`},
				{"/docs/assets/openapi.js", "apiDescriptionDocument"},
				{"/docs/assets/web-components.min.js", "elements-api"},
				{"/docs/assets/styles.min.css", ".sl-elements"},
			} {
				output.Reset()
				observations = 0
				response := httptest.NewRecorder()
				router.ServeHTTP(response, httptest.NewRequest(http.MethodGet, prefix+tc.path, nil))
				if response.Code != http.StatusOK || response.Header().Get(TraceHeader) == "" || !strings.Contains(response.Body.String(), tc.contains) {
					t.Fatalf("%s%s = %d %s", prefix, tc.path, response.Code, response.Body.String())
				}
				if output.Len() != 0 || observations != 0 {
					t.Fatalf("模块文档路由未自动忽略: path=%s%s, Observe=%d", prefix, tc.path, observations)
				}
				if tc.path == "/docs" || tc.path == "/docs/app" || tc.path == "/docs/admin" {
					if !strings.Contains(response.Body.String(), `<link rel="icon" href="data:,"`) {
						t.Fatalf("文档页面 %s%s 缺少内联图标", prefix, tc.path)
					}
				}
				if tc.path == "/docs/admin" {
					for _, want := range []string{
						`href="` + prefix + `/docs/app"`,
						`href="` + prefix + `/docs/admin" aria-current="page"`,
						"Admin &lt;&amp;&gt;",
						`src="` + prefix + `/docs/assets/web-components.min.js"`,
					} {
						if !strings.Contains(response.Body.String(), want) {
							t.Fatalf("页面缺少导航、转义或共享资源: %s", want)
						}
					}
				}
			}
			for _, path := range []string{
				"/favicon.ico",
				"/docs/missing", "/openapi/missing.json", "/openapi/doc.json",
				"/elements", "/elements/app", "/elements/admin",
				"/elements/assets/web-components.min.js", "/elements/assets/styles.min.css", "/elements/assets/openapi.js",
			} {
				output.Reset()
				observations = 0
				response := httptest.NewRecorder()
				req := httptest.NewRequest(http.MethodGet, prefix+path, nil)
				req.Header.Set(TraceHeader, "request-id")
				router.ServeHTTP(response, req)
				if response.Code != http.StatusNotFound {
					t.Fatalf("未注册的文档路径 %s%s = %d，预期 404", prefix, path, response.Code)
				}
				if len(accessLogRecords(t, output)) != 1 || observations != 1 {
					t.Fatalf("未匹配的模块文档请求被忽略: path=%s%s, Observe=%d", prefix, path, observations)
				}
			}
		}
		for _, tc := range []struct{ method, path string }{
			{http.MethodGet, "/favicon.ico"},
			{http.MethodPost, "/docs"},
			{http.MethodGet, "/docs/probe"},
			{http.MethodGet, "/openapi/missing.json"},
		} {
			response := httptest.NewRecorder()
			router.ServeHTTP(response, httptest.NewRequest(tc.method, tc.path, nil))
			if response.Code != http.StatusBadRequest {
				t.Errorf("%s %s 缺少 %s 时返回 %d", tc.method, tc.path, TraceHeader, response.Code)
			}
		}
	})
}

func TestRegisterOpenAPIRejectsInvalidModules(t *testing.T) {
	for _, modules := range [][]OpenAPIModule{
		{{Name: ""}}, {{Name: "../app"}}, {{Name: "app/admin"}}, {{Name: "app?x"}},
		{{Name: "app"}, {Name: "app"}},
	} {
		router, err := New(Config{DisableAccessLog: true})
		if err != nil {
			t.Fatal(err)
		}
		if err := RegisterOpenAPI(&router.RouterGroup, modules...); err == nil || !strings.Contains(err.Error(), "module name") {
			t.Fatalf("应优先校验模块名: %+v, err=%v", modules, err)
		}
		if len(router.Routes()) != 0 {
			t.Fatal("校验失败不应留下路由")
		}
	}
}
