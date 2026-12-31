package elasticsearchx

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
)

// ErrNotFound 表示 Get 查询的文档不存在。
var ErrNotFound = errors.New("elasticsearchx: document not found")

// HTTPError 表示 Elasticsearch 返回非成功的 HTTP 状态。
type HTTPError struct {
	Status    int
	Type      string
	Reason    string
	RootCause []ErrorCause
	CausedBy  *ErrorCause
}

// ErrorCause 保留 ES 返回的结构化原因，供调用方显式诊断；不自动进入错误文本或概要日志。
type ErrorCause struct {
	Type     string      `json:"type"`
	Reason   string      `json:"reason"`
	CausedBy *ErrorCause `json:"caused_by"`
}

func (e *HTTPError) Error() string {
	return fmt.Sprintf("elasticsearchx: HTTP %d, type %q", e.Status, e.Type)
}

// PartialSearchError 表示搜索响应已完整解析，但超时或分片失败使结果可能不完整。
// Search 同时返回已有结果；可通过 errors.As 识别，组合错误中的其他失败仍须处理。
type PartialSearchError struct {
	TimedOut     bool
	FailedShards int
}

func (e *PartialSearchError) Error() string {
	return fmt.Sprintf("elasticsearchx: partial search response: timed_out=%t, failed_shards=%d", e.TimedOut, e.FailedShards)
}

// Total 描述搜索命中数量；Relation 为 eq 时数量准确，为 gte 时仅表示下限。
type Total struct {
	Value    uint64 `json:"value"`
	Relation string `json:"relation"`
}

// ShardsInfo 描述搜索分片的执行状态，Failures 保留失败原因的原始 JSON。
type ShardsInfo struct {
	Total      int             `json:"total"`
	Successful int             `json:"successful"`
	Skipped    int             `json:"skipped"`
	Failed     int             `json:"failed"`
	Failures   json.RawMessage `json:"failures"`
}

// SearchResult 是扁平的搜索结果，保留命中与聚合的原始 JSON，避免业务 ID 经 float64 丢失精度。
// 超时或分片失败时与 PartialSearchError 一起返回，调用方按业务要求处理部分结果。
// 提前终止本身不产生 PartialSearchError，调用方按需检查 TerminatedEarly。
type SearchResult struct {
	Total           *Total // 未统计总数时为 nil，与零命中区分。
	Hits            json.RawMessage
	Aggregations    json.RawMessage
	TimedOut        bool
	Shards          ShardsInfo
	TerminatedEarly *bool // 服务端未返回提前终止标记时为 nil。
}

// Search 在指定索引执行调用方提供的 DSL。
// 超时或分片失败时同时返回已有结果及 *PartialSearchError，不将部分结果当作完整成功。
// 此时若 Body 关闭也失败，结果仍保留，返回的错误链同时包含关闭错误。
func (c *Client) Search(ctx context.Context, index string, dsl any) (SearchResult, error) {
	if dsl == nil {
		return SearchResult{}, errors.New("elasticsearchx: nil search DSL")
	}
	var payload struct {
		Hits struct {
			Total *Total          `json:"total"`
			Hits  json.RawMessage `json:"hits"`
		} `json:"hits"`
		Aggregations    json.RawMessage `json:"aggregations"`
		TimedOut        bool            `json:"timed_out"`
		Shards          ShardsInfo      `json:"_shards"`
		TerminatedEarly *bool           `json:"terminated_early"`
	}
	var partialErr *PartialSearchError
	op := operation{
		name:  "search",
		index: index,
	}
	err := c.jsonRequest(ctx, http.MethodPost, "_search", op, dsl, func(data []byte) error {
		if err := json.Unmarshal(data, &payload); err != nil {
			return fmt.Errorf("elasticsearchx: decode search response: %w", err)
		}
		// 只检查已解码的原始值类型，避免重复解码或丢失整数精度。
		hits := bytes.TrimSpace(payload.Hits.Hits)
		if len(hits) == 0 || hits[0] != '[' {
			return errors.New("elasticsearchx: missing or invalid search hits array")
		}
		if payload.TimedOut || payload.Shards.Failed > 0 {
			partialErr = &PartialSearchError{
				TimedOut:     payload.TimedOut,
				FailedShards: payload.Shards.Failed,
			}
			return partialErr
		}
		return nil
	})
	// 仅保留已完整解码并确认的部分结果；读取、解析等失败仍返回零值。
	if err != nil && partialErr == nil {
		return SearchResult{}, err
	}
	return SearchResult{
		Total:           payload.Hits.Total,
		Hits:            payload.Hits.Hits,
		Aggregations:    payload.Aggregations,
		TimedOut:        payload.TimedOut,
		Shards:          payload.Shards,
		TerminatedEarly: payload.TerminatedEarly,
	}, err
}

// Count 返回匹配 DSL 的文档数；分片失败时返回零值及错误，不接受部分计数。
func (c *Client) Count(ctx context.Context, index string, dsl any) (int64, error) {
	if dsl == nil {
		return 0, errors.New("elasticsearchx: nil count DSL")
	}
	var payload struct {
		Count  *int64     `json:"count"`
		Shards ShardsInfo `json:"_shards"`
	}
	op := operation{
		name:  "count",
		index: index,
	}
	err := c.jsonRequest(ctx, http.MethodPost, "_count", op, dsl, func(data []byte) error {
		if err := json.Unmarshal(data, &payload); err != nil {
			return fmt.Errorf("elasticsearchx: decode count response: %w", err)
		}
		if payload.Count == nil {
			return errors.New("elasticsearchx: incomplete count response")
		}
		if payload.Shards.Failed > 0 {
			return fmt.Errorf("elasticsearchx: count response has %d failed shards", payload.Shards.Failed)
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	return *payload.Count, nil
}

// Get 返回文档的 _source；不存在时返回 ErrNotFound。
// 文档存在但禁用 _source 时返回 (nil, nil)；无效响应返回错误。
func (c *Client) Get(ctx context.Context, index, id string) (json.RawMessage, error) {
	if id == "" {
		return nil, errors.New("elasticsearchx: empty document ID")
	}
	var payload struct {
		Found  *bool           `json:"found"`
		Source json.RawMessage `json:"_source"`
	}
	op := operation{
		name:  "get",
		index: index,
	}
	err := c.request(ctx, http.MethodGet, "_doc/"+url.PathEscape(id), op, nil, "", func(data []byte) error {
		if err := json.Unmarshal(data, &payload); err != nil {
			return fmt.Errorf("elasticsearchx: decode get response: %w", err)
		}
		if payload.Found == nil || !*payload.Found {
			return errors.New("elasticsearchx: missing or invalid get found flag")
		}
		// 禁用 _source 的索引会省略该字段；存在时必须是完整 JSON 对象。
		source := bytes.TrimSpace(payload.Source)
		if payload.Source != nil && (len(source) == 0 || source[0] != '{') {
			return errors.New("elasticsearchx: invalid get source object")
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return payload.Source, nil
}

// Index 按显式文档 ID 创建或整体覆盖文档。
// 主分片写入成功时，副本失败不返回错误；开启请求日志时以 Warn 记录失败分片数。
func (c *Client) Index(ctx context.Context, index, id string, document any) error {
	if id == "" || document == nil {
		return errors.New("elasticsearchx: empty document ID or content")
	}
	var failedShards int
	op := operation{
		name:         "index",
		index:        index,
		failedShards: &failedShards,
	}
	return c.jsonRequest(ctx, http.MethodPut, "_doc/"+url.PathEscape(id), op, document, op.decodeWrite)
}

// Delete 按 ID 删除文档。确认文档已不存在时返回 nil，索引缺失仍返回 *HTTPError。
func (c *Client) Delete(ctx context.Context, index, id string) error {
	if id == "" {
		return errors.New("elasticsearchx: empty document ID")
	}
	var failedShards int
	op := operation{
		name:         "delete",
		index:        index,
		failedShards: &failedShards,
	}
	return c.request(ctx, http.MethodDelete, "_doc/"+url.PathEscape(id), op, nil, "", op.decodeWrite)
}

// Update 按 ID 部分更新已有文档，内容无变化也视为成功。索引须启用 _source。
// patch 应编码为 JSON 对象。文档缺失或版本冲突返回 *HTTPError，不自动插入或重试。
func (c *Client) Update(ctx context.Context, index, id string, patch any) error {
	if id == "" || patch == nil {
		return errors.New("elasticsearchx: empty document ID or patch")
	}
	var failedShards int
	op := operation{
		name:         "update",
		index:        index,
		failedShards: &failedShards,
	}
	body := struct {
		Doc any `json:"doc"`
	}{Doc: patch}
	return c.jsonRequest(ctx, http.MethodPost, "_update/"+url.PathEscape(id), op, &body, op.decodeWrite)
}

type writeResponse struct {
	Result string `json:"result"`
	Shards struct {
		Total      *int `json:"total"`
		Successful *int `json:"successful"`
		Failed     *int `json:"failed"`
	} `json:"_shards"`
}

func (op operation) decodeWrite(data []byte) error {
	var payload writeResponse
	if err := json.Unmarshal(data, &payload); err != nil {
		return fmt.Errorf("elasticsearchx: decode %s response: %w", op.name, err)
	}
	// Index 保留非空结果，包括 ingest pipeline 丢弃文档时的 noop。
	switch op.name {
	case "delete":
		if payload.Result != "deleted" {
			return errors.New("elasticsearchx: invalid delete result")
		}
	case "update":
		if payload.Result != "updated" && payload.Result != "noop" {
			return errors.New("elasticsearchx: invalid update result")
		}
	}
	return op.checkWriteShards(payload)
}

func (op operation) checkWriteShards(payload writeResponse) error {
	if payload.Result == "" || payload.Shards.Total == nil || payload.Shards.Successful == nil || payload.Shards.Failed == nil {
		return fmt.Errorf("elasticsearchx: incomplete %s response", op.name)
	}
	total, successful, failed := *payload.Shards.Total, *payload.Shards.Successful, *payload.Shards.Failed
	// 未分配副本不计为失败，noop 允许零分片。用减法检查上界，避免计数相加溢出。
	if total < 0 || successful < 0 || failed < 0 || successful > total || failed > total-successful {
		return fmt.Errorf("elasticsearchx: invalid %s shard counts", op.name)
	}
	// 副本失败只用于观测，不改变主分片写入成功的结果。
	*op.failedShards = failed
	return nil
}
