//go:build !with_openapi

package ginx

import (
	"errors"

	"github.com/gin-gonic/gin"
)

// RegisterOpenAPI 在普通构建中返回启用文档所需的构建标签。
func RegisterOpenAPI(*gin.RouterGroup, ...OpenAPIModule) error {
	return errors.New("ginx: RegisterOpenAPI requires the with_openapi build tag")
}
