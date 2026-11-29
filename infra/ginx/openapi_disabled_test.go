//go:build !with_openapi

package ginx

import (
	"os/exec"
	"slices"
	"strings"
	"testing"
)

func TestDefaultBuildExcludesOpenAPI(t *testing.T) {
	// 检查编译器输入，避免链接器裁掉资源后掩盖普通构建的依赖回归。
	const inputs = `{{join .Deps "\n"}}{{"\n"}}{{join .EmbedFiles "\n"}}`
	out, err := exec.CommandContext(t.Context(), "go", "list", "-tags=", "-f", inputs, ".").CombinedOutput()
	if err != nil {
		t.Fatalf("go list: %v\n%s", err, out)
	}
	filesAndPackages := strings.Fields(string(out))
	for _, input := range []string{"github.com/swaggo/swag", "openapi.js", "elements/styles.min.css", "elements/web-components.min.js"} {
		if slices.Contains(filesAndPackages, input) {
			t.Errorf("无标签构建包含 OpenAPI 编译输入 %q", input)
		}
	}
}

func TestRegisterOpenAPIRequiresBuildTag(t *testing.T) {
	router, err := New(Config{})
	if err != nil {
		t.Fatal(err)
	}
	err = RegisterOpenAPI(&router.RouterGroup)
	if err == nil || !strings.Contains(err.Error(), "with_openapi") || len(router.Routes()) != 0 {
		t.Fatalf("无标签注册文档返回 %v，路由 %v", err, router.Routes())
	}
}
