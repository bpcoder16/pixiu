package elasticsearchx

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
)

// bulkKind 指定服务端的批量操作语义。
type bulkKind string

const (
	bulkIndex  bulkKind = "index"  // 新增或整篇覆盖。
	bulkCreate bulkKind = "create" // 仅新增，ID 已存在时失败。
	bulkUpdate bulkKind = "update" // 部分更新，默认不插入缺失文档。
	bulkDelete bulkKind = "delete" // 删除，文档已不存在也视为完成。
)

// VersionType 指定 index/delete 动作的外部版本比较方式。
type VersionType string

const (
	VersionExternal    VersionType = "external"
	VersionExternalGTE VersionType = "external_gte"
)

// BulkAction 表示一个批量动作，通过 NewBulkIndex、NewBulkCreate、NewBulkDelete
// 或三个 update 构造函数创建；零值不可用，所有动作均要求显式 ID。
// index/delete 可通过 WithExternalVersion 设置外部版本。
// 构造函数只组装动作，必要参数由 Bulk 在发送前统一校验。
type BulkAction struct {
	kind            bulkKind
	id              string
	document        any
	updateMode      bulkUpdateMode
	initialDocument any

	version            int64
	versionType        VersionType
	hasExternalVersion bool
}

type bulkUpdateMode uint8

const (
	bulkUpdateOnly        bulkUpdateMode = iota // 仅部分更新，文档不存在时失败。
	bulkUpdateDocAsUpsert                       // 部分更新，文档不存在时插入同一份 document。
	bulkUpdateWithInitial                       // 部分更新，文档不存在时插入独立的 initialDocument。
)

// NewBulkIndex 构造文档写入动作；文档不存在时新增，存在时整篇覆盖。
func NewBulkIndex(id string, document any) BulkAction {
	return BulkAction{
		kind:     bulkIndex,
		id:       id,
		document: document,
	}
}

// NewBulkCreate 构造仅新增动作；文档 ID 已存在时失败。
func NewBulkCreate(id string, document any) BulkAction {
	return BulkAction{
		kind:     bulkCreate,
		id:       id,
		document: document,
	}
}

// NewBulkDelete 构造删除动作；文档已不存在也视为完成。
func NewBulkDelete(id string) BulkAction {
	return BulkAction{
		kind: bulkDelete,
		id:   id,
	}
}

// NewBulkUpdate 构造部分更新动作；文档不存在时失败。
func NewBulkUpdate(id string, patch any) BulkAction {
	return BulkAction{
		kind:       bulkUpdate,
		id:         id,
		document:   patch,
		updateMode: bulkUpdateOnly,
	}
}

// NewBulkUpsert 构造部分更新动作；文档不存在时插入同一份 document。
func NewBulkUpsert(id string, document any) BulkAction {
	action := NewBulkUpdate(id, document)
	action.updateMode = bulkUpdateDocAsUpsert
	return action
}

// NewBulkUpsertWithInitial 构造部分更新动作；存在时更新 patch，不存在时插入 initialDocument。
// patch 和 initialDocument 均须提供，缺失时由 Bulk 返回错误。
func NewBulkUpsertWithInitial(id string, patch, initialDocument any) BulkAction {
	action := NewBulkUpdate(id, patch)
	// 单独记录模式，确保缺失插入文档时不会静默退化成普通更新。
	action.updateMode = bulkUpdateWithInitial
	action.initialDocument = initialDocument
	return action
}

// WithExternalVersion 返回设置外部版本后的动作副本，不修改原动作，也不深拷贝文档。
// 仅适用于 index/delete；版本号须非负，versionType 须为 VersionExternal 或 VersionExternalGTE。
// 参数由 Bulk 在发送前统一校验。
func (a BulkAction) WithExternalVersion(version int64, versionType VersionType) BulkAction {
	a.version = version
	a.versionType = versionType
	// 区分未设置与显式传入零值参数，避免无效参数被静默忽略。
	a.hasExternalVersion = true
	return a
}

// BulkFailure 保留失败项供调用方判断是否重试或忽略。
type BulkFailure struct {
	// Position 是原始 actions 中从 0 开始的下标，重复 ID 也能定位具体动作。
	Position int
	ID       string
	Status   int
	Type     string
	Reason   string
}

// BulkResult 汇总服务端逐项操作结果；Succeeded 包含删除时文档已不存在的动作。
// 仅副本失败不改变动作的成功结果，也不进入 Failures。
type BulkResult struct {
	Succeeded int
	Failures  []BulkFailure
	// FailedShards 按成功动作累加副本失败数，不对物理分片去重；仅用于观测，不应据此重试。
	FailedShards int
}

// BulkError 表示 HTTP 成功但至少一个批量动作失败。
type BulkError struct{ Failed int }

func (e *BulkError) Error() string {
	return fmt.Sprintf("elasticsearchx: %d bulk actions failed", e.Failed)
}

// Bulk 执行一批动作。逐项失败时同时返回结果和 *BulkError。
// 响应无效或 errors 与逐项结果矛盾时返回零值和错误，不能据此判断哪些动作已执行。
// 响应校验通过后，即使关闭响应体失败也保留结果。
func (c *Client) Bulk(ctx context.Context, index string, actions []BulkAction) (BulkResult, error) {
	if len(actions) == 0 {
		return BulkResult{}, nil
	}
	body, err := encodeBulk(actions)
	if err != nil {
		return BulkResult{}, err
	}
	var result BulkResult
	op := operation{
		name:         "bulk",
		index:        index,
		bulk:         &result,
		failedShards: &result.FailedShards,
	}
	err = c.request(ctx, http.MethodPost, "_bulk", op, body, "application/x-ndjson", func(data []byte) error {
		var err error
		result, err = decodeBulk(data, actions)
		return err
	})
	return result, err
}

// 请求元数据和响应项使用相同的动作名，每项只对应一个动作。
type bulkItem[T any] struct {
	Index  *T `json:"index,omitempty"`
	Create *T `json:"create,omitempty"`
	Update *T `json:"update,omitempty"`
	Delete *T `json:"delete,omitempty"`
}

type bulkMetadata struct {
	ID          string      `json:"_id"`
	Version     *int64      `json:"version,omitempty"` // 显式版本 0 也要发送。
	VersionType VersionType `json:"version_type,omitempty"`
}

type bulkUpdateBody struct {
	Doc         any  `json:"doc"`
	DocAsUpsert bool `json:"doc_as_upsert,omitempty"`
	Upsert      any  `json:"upsert,omitempty"`
}

func encodeBulk(actions []BulkAction) ([]byte, error) {
	var body bytes.Buffer
	// 按小文档混合批次估算初始容量，大文档由 Buffer 按需扩容。
	body.Grow(len(actions) * 80)
	encoder := json.NewEncoder(&body)
	// Encode 同步写完一行，每次用完整赋值重置可选字段，避免跨动作残留。
	var metadata bulkMetadata
	var line bulkItem[bulkMetadata]
	var update bulkUpdateBody
	for i := range actions {
		action := &actions[i]
		if action.id == "" {
			return nil, errors.New("elasticsearchx: bulk action requires document ID")
		}
		metadata = bulkMetadata{ID: action.id}
		switch action.kind {
		case bulkIndex:
			line = bulkItem[bulkMetadata]{Index: &metadata}
		case bulkCreate:
			line = bulkItem[bulkMetadata]{Create: &metadata}
		case bulkUpdate:
			line = bulkItem[bulkMetadata]{Update: &metadata}
		case bulkDelete:
			line = bulkItem[bulkMetadata]{Delete: &metadata}
		default:
			return nil, errors.New("elasticsearchx: invalid bulk action kind")
		}
		if action.kind != bulkDelete && action.document == nil {
			return nil, errors.New("elasticsearchx: bulk action requires document")
		}
		if action.hasExternalVersion {
			if (action.kind != bulkIndex && action.kind != bulkDelete) || action.version < 0 || (action.versionType != VersionExternal && action.versionType != VersionExternalGTE) {
				return nil, errors.New("elasticsearchx: invalid bulk external version")
			}
			metadata.Version = &action.version
			metadata.VersionType = action.versionType
		}
		if err := encoder.Encode(&line); err != nil {
			return nil, fmt.Errorf("elasticsearchx: encode bulk metadata: %w", err)
		}
		switch action.kind {
		case bulkDelete:
			// delete 只有元数据行，额外写入文档行会破坏后续动作的 NDJSON 边界。
			continue
		case bulkUpdate:
			update = bulkUpdateBody{Doc: action.document}
			switch action.updateMode {
			case bulkUpdateOnly:
				// 普通更新只发送 doc，不附带插入选项。
			case bulkUpdateDocAsUpsert:
				update.DocAsUpsert = true
			case bulkUpdateWithInitial:
				if action.initialDocument == nil {
					return nil, errors.New("elasticsearchx: bulk upsert requires initial document")
				}
				update.Upsert = action.initialDocument
			default:
				return nil, errors.New("elasticsearchx: invalid bulk update mode")
			}
			if err := encoder.Encode(&update); err != nil {
				return nil, fmt.Errorf("elasticsearchx: encode bulk update: %w", err)
			}
		default:
			if err := encoder.Encode(action.document); err != nil {
				return nil, fmt.Errorf("elasticsearchx: encode bulk document: %w", err)
			}
		}
	}
	return body.Bytes(), nil
}

type bulkItemResult struct {
	ID     string `json:"_id"`
	Status int    `json:"status"`
	Shards struct {
		Failed int `json:"failed"`
	} `json:"_shards"`
	Error *struct {
		Type   string `json:"type"`
		Reason string `json:"reason"`
	} `json:"error"`
}

// 只接受与原动作匹配的非空结果，其他已知动作必须为空。
func (item bulkItem[T]) match(kind bulkKind) *T {
	switch {
	case kind == bulkIndex && item.Create == nil && item.Update == nil && item.Delete == nil:
		return item.Index
	case kind == bulkCreate && item.Index == nil && item.Update == nil && item.Delete == nil:
		return item.Create
	case kind == bulkUpdate && item.Index == nil && item.Create == nil && item.Delete == nil:
		return item.Update
	case kind == bulkDelete && item.Index == nil && item.Create == nil && item.Update == nil:
		return item.Delete
	}
	return nil
}

func decodeBulk(data []byte, actions []BulkAction) (BulkResult, error) {
	var payload struct {
		Errors *bool                      `json:"errors"`
		Items  []bulkItem[bulkItemResult] `json:"items"`
	}
	payload.Items = make([]bulkItem[bulkItemResult], 0, len(actions))
	if err := json.Unmarshal(data, &payload); err != nil {
		return BulkResult{}, fmt.Errorf("elasticsearchx: decode bulk response: %w", err)
	}
	if payload.Errors == nil {
		return BulkResult{}, errors.New("elasticsearchx: bulk errors flag missing")
	}
	if len(payload.Items) != len(actions) {
		return BulkResult{}, errors.New("elasticsearchx: bulk item count mismatch")
	}
	result := BulkResult{}
	for i, item := range payload.Items {
		value := item.match(actions[i].kind)
		if value == nil || value.Status < 100 || value.Status > 599 || value.Shards.Failed < 0 {
			return BulkResult{}, errors.New("elasticsearchx: malformed bulk item")
		}
		succeeded := value.Status >= 200 && value.Status < 300
		// delete 的 404 在无 error 时视为已完成，不依赖 result 的具体值。
		if actions[i].kind == bulkDelete && value.Status == http.StatusNotFound {
			succeeded = true
		}
		if succeeded && value.Error == nil {
			result.Succeeded++
			// 主分片写入已完成，副本恢复由 ES 负责，不将副本异常视为动作失败。
			result.FailedShards += value.Shards.Failed
			continue
		}
		failure := BulkFailure{
			Position: i,
			ID:       value.ID,
			Status:   value.Status,
		}
		if failure.ID == "" {
			failure.ID = actions[i].id
		}
		if value.Error != nil {
			failure.Type, failure.Reason = value.Error.Type, value.Error.Reason
		}
		result.Failures = append(result.Failures, failure)
	}
	if *payload.Errors != (len(result.Failures) > 0) {
		return BulkResult{}, errors.New("elasticsearchx: inconsistent bulk response")
	}
	if len(result.Failures) != 0 {
		return result, &BulkError{Failed: len(result.Failures)}
	}
	return result, nil
}
