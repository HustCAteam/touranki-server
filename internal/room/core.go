// Package room 实现房间生命周期与「按收件人分发」的权威逻辑（docs/server.md）。
//
// 注意事项：本包是 Server 里唯一知道「谁在对局里、这份数据该给谁」的地方。
// 它不做任何规则判断 —— 合法性、时机、射程、胜负全部由 Core 判定（docs/server.md）。
package room

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"

	"go.uber.org/zap"

	tourankicore "touranki-core"

	"touranki-server/internal/api"
)

// coreEngine 是 Core 门面里 Server 需要的全部能力：字节进、字节出 + 合法动作枚举。
//
// 注意事项：抽成接口是为了让测试能注入会 panic / 报错的实现，验证进程内调用的
// 兜底路径（Core 是进程内库，它崩就是 Server 崩）。生产路径传 *tourankicore.Core。
type coreEngine interface {
	Handle(ctx context.Context, req []byte) ([]byte, error)
	HandlePlayer(ctx context.Context, req []byte) ([]byte, error)
	DeleteGame(ctx context.Context, gameID string) error
	// LegalActions 返回某玩家此刻可以合法提交的全部 action（../touranki-core/docs/engine.md）。
	//
	// 当前窗口仅为行动者查询，其他人不能共用该列表。
	LegalActions(gameID, playerID string) ([]tourankicore.LegalAction, error)
}

// legalActionsEmpty 是无合法动作时下发的形状：空数组（前端据此渲染「只能等待」）。
//
// 注意事项：不能下发 JSON null —— 前端要区分「空列表」与「字段缺失」。
var legalActionsEmpty = json.RawMessage(`[]`)

// coreBridge 是 Server 调用 Core 的唯一入口（docs/server.md）。
//
// 注意事项：Server 只允许 import Core 根包 tourankicore，不得 import
// touranki-core/internal/...；因此这里只使用 Handle 的字节进 / 字节出契约。
type coreBridge struct {
	core   coreEngine
	logger *zap.Logger
}

// coreRequest 是发给 Core 的请求信封（../touranki-core/docs/engine.md）。
//
// 注意事项：Protocol / GameID / From 由 Server 注入，永不采信前端（docs/server.md）。
type coreRequest struct {
	Protocol  int             `json:"protocol"`
	RequestID string          `json:"request_id"`
	GameID    string          `json:"game_id"`
	From      string          `json:"from,omitempty"`
	Action    json.RawMessage `json:"action"`
}

type coreError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// coreResponse 是 Core 响应信封中 Server 需要理解的部分（../touranki-core/docs/engine.md）。
//
// 注意事项：State / Views / Pending / Events 保持原始 JSON，避免二次编码造成
// 与 Core 协议漂移。
type coreResponse struct {
	RequestID string              `json:"request_id"`
	Seq       int64               `json:"seq"`
	OK        bool                `json:"ok"`
	Error     *coreError          `json:"error"`
	State     json.RawMessage     `json:"state"`
	Views     map[string]coreView `json:"views"`
	Pending   json.RawMessage     `json:"pending"`
	Events    []json.RawMessage   `json:"events"`
}

// coreView 是 Core 的「一名玩家的自包含视图」（../touranki-core/docs/engine.md）。
//
// 注意事项：对外协议里的 private 是这里的 Private 部分，而不是整个视图对象；
// EventOverrides 按本批原始事件下标替换，不能整表转发。
type coreView struct {
	Private        json.RawMessage         `json:"private"`
	EventOverrides map[int]json.RawMessage `json:"event_overrides,omitempty"`
}

// outcome 是一次 Core 调用的结果摘要，供分发使用。
type outcome struct {
	requestID string
	seq       int64
	ok        bool
	err       *api.Error
	state     json.RawMessage
	views     map[string]coreView
	pending   json.RawMessage
	// pendingTo 是 pending.player；为空表示当前没有待处理选择。
	pendingTo string
	events    []coreEvent
	// finished 表示本次结果让对局结束。
	finished   bool
	turnPlayer string
	promptID   string
}

// coreEvent 保留事件原文，只解析分发所需的可见性字段（docs/server.md）。
type coreEvent struct {
	seq        int64
	visibility string
	to         []string
	raw        json.RawMessage
}

// call 组装请求、调用 Core，并把响应解析成 outcome。
//
// 参数：
//   - ctx context.Context：调用上下文。
//   - request coreRequest：已由 Server 填好 game_id / from 的请求。
//
// 返回值：
//   - outcome：解析后的结果摘要。
//   - error：Core 不可用（含 panic）或响应无法解析时非空。
func (b *coreBridge) call(ctx context.Context, request coreRequest) (outcome, error) {
	payload, err := json.Marshal(request)
	if err != nil {
		return outcome{}, fmt.Errorf("room: marshal core request: %w", err)
	}
	raw, err := b.handle(ctx, payload, request.From != "")
	if err != nil {
		return outcome{}, err
	}
	var parsed coreResponse
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return outcome{}, fmt.Errorf("room: decode core response: %w", err)
	}
	if !parsed.OK && parsed.Error == nil || parsed.OK && isJSONNull(parsed.State) {
		return outcome{}, fmt.Errorf("room: incomplete core response")
	}
	return buildOutcome(parsed)
}

// handle 调用 Core 并兜住 panic。
//
// 注意事项：Core 是进程内库调用，它的一次 panic 会带走整个 Server；这里必须
// recover 并转成 INTERNAL，而不是让进程退出。
func (b *coreBridge) handle(ctx context.Context, payload []byte, player bool) (raw []byte, err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			b.logger.Error("core panicked")
			err = fmt.Errorf("room: core panicked")
		}
	}()
	if player {
		return b.core.HandlePlayer(ctx, payload)
	}
	return b.core.Handle(ctx, payload)
}

func (b *coreBridge) deleteGame(ctx context.Context, id string) (err error) {
	defer func() {
		if recover() != nil {
			err = fmt.Errorf("room: core panicked deleting game")
		}
	}()
	return b.core.DeleteGame(ctx, id)
}

// legal 调用 Core 的合法动作枚举并把 panic 转成错误。
func (b *coreBridge) legal(gameID, playerID string) (actions []tourankicore.LegalAction, err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			b.logger.Error("core panicked")
			err = fmt.Errorf("room: core panicked")
		}
	}()
	return b.core.LegalActions(gameID, playerID)
}

func buildOutcome(parsed coreResponse) (outcome, error) {
	result := outcome{
		requestID: parsed.RequestID,
		seq:       parsed.Seq,
		ok:        parsed.OK,
		state:     parsed.State,
		views:     parsed.Views,
		pending:   parsed.Pending,
	}
	if parsed.Error != nil {
		result.err = api.NewError(parsed.Error.Code, parsed.Error.Message)
	}
	if isJSONNull(parsed.Pending) {
		result.pending = nil
	} else {
		var pending struct {
			Player   string `json:"player"`
			PromptID string `json:"prompt_id"`
		}
		if err := json.Unmarshal(parsed.Pending, &pending); err != nil {
			return outcome{}, fmt.Errorf("room: decode pending: %w", err)
		}
		result.pendingTo = pending.Player
		result.promptID = pending.PromptID
	}
	result.events = make([]coreEvent, len(parsed.Events))
	for index, raw := range parsed.Events {
		var header struct {
			Seq        int64    `json:"seq"`
			Visibility string   `json:"visibility"`
			To         []string `json:"to"`
		}
		if err := json.Unmarshal(raw, &header); err != nil {
			return outcome{}, fmt.Errorf("room: decode event: %w", err)
		}
		result.events[index] = coreEvent{
			seq:        header.Seq,
			visibility: header.Visibility,
			to:         header.To,
			raw:        raw,
		}
	}
	if !isJSONNull(parsed.State) {
		var state struct {
			Phase  string          `json:"phase"`
			Result json.RawMessage `json:"result"`
			Turn   struct {
				Player string `json:"player"`
			} `json:"turn"`
		}
		if err := json.Unmarshal(parsed.State, &state); err != nil {
			return outcome{}, fmt.Errorf("room: decode state: %w", err)
		}
		result.finished = state.Phase == "finished" || !isJSONNull(state.Result)
		result.turnPlayer = state.Turn.Player
	}
	return result, nil
}

// isJSONNull 判断一段原始 JSON 是否缺失或为 null。
func isJSONNull(raw json.RawMessage) bool {
	trimmed := bytes.TrimSpace(raw)
	return len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null"))
}
