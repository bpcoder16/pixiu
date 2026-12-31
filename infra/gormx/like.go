package gormx

import (
	"strings"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

var likeReplacer = strings.NewReplacer("!", "!!", "%", "!%", "_", "!_")

// escapeLike 将关键词中的 LIKE 特殊字符按原文转义，查询须配合 ESCAPE '!' 使用。
// 不添加两侧的 %，由调用方决定匹配范围。
func escapeLike(keyword string) string {
	return likeReplacer.Replace(keyword)
}

// WhereLikeContains 追加 LIKE 条件，匹配指定列中包含 keyword 原文的记录。
// tx 须为非 nil 的 GORM 会话，数据库须支持 LIKE ... ESCAPE '!'。
// queryKey 须为代码指定的非空列名（如 title 或 r.title），不得直接使用外部输入或 SQL 表达式。
// 空关键词原样返回 tx。非空关键词中的 !、%、_ 经转义后按字面匹配，匹配模式通过参数绑定。
func WhereLikeContains(tx *gorm.DB, queryKey, keyword string) *gorm.DB {
	if keyword == "" {
		return tx
	}
	return tx.Where("? LIKE ? ESCAPE '!'", clause.Column{Name: queryKey}, "%"+escapeLike(keyword)+"%")
}
