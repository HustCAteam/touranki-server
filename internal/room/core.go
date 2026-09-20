// Package room 实现房间生命周期与「按收件人分发」的权威逻辑（README §1、§7）。
//
// 注意事项：本包是 Server 里唯一知道「谁在对局里、这份数据该给谁」的地方。
// 它不做任何规则判断 —— 合法性、时机、射程、胜负全部由 Core 判定（README §1）。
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
	// LegalActions 返回某玩家此刻可以合法提交的全部 action（Core README 4.10）。
	//
	// 注意事项：它是 Server「不复制规则」的抓手 —— 前端只按这份列表提供操作，
	// 因此这里按收件人逐个调用，不做跨玩家合并。
	LegalActions(gameID, playerID string) ([]tourankicore.LegalAction, error)
}

// legalActionsEmpty 是无合法动作时下发的形状：空数组（前端据此渲染「只能等待」）。
//
// 注意事项：不能下发 JSON null —— 前端要区分「空列表」与「字段缺失」。
var legalActionsEmpty = json.RawMessage(`[]`)

// coreBridge 是 Server 调用 Core 的唯一入口（README §2）。
//
// 注意事项：Server 只允许 import Core 根包 tourankicore，不得 import
// touranki-core/internal/...；因此这里只使用 Handle 的字节进 / 字节出契约。
type coreBridge struct {
	core   coreEngine
	logger *zap.Logger
}

// coreRequest 是发给 Core 的请求信封（Core README 4.1）。
//
// 注意事项：Protocol / GameID / From 由 Server 注入，永不采信前端（README §2、§8）。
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

// coreResponse 是 Core 响应信封中 Server 需要理解的部分（Core README 5.1）。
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

// coreView 是 Core 的「一名玩家的自包含视图」（Core README 5.3）。
//
// 注意事项：对外协议里的 private 是这里的 Private 部分，而不是整个视图对象；
// Public 与顶层 state 相同，因此 Server 不需要转发它（README 5.2）。
type coreView struct {
	Public  json.RawMessage `json:"public"`
	Private json.RawMessage `json:"private"`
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
	finished bool
	// turnPlayer 是 Core 给出的当前回合玩家；turnStep 是当前回合步骤；round 是轮次。
	//
	// 注意事项：协议里没有「第几个回合」字段（state.turn 只有 player/step/extra_turns），
	// 轮次用 state.round —— 同一名玩家每轮只行动一次，因此它足以给「同一回合只记一次超时」做键。
	turnPlayer string
	turnStep   string
	round      int
	// legalAttackTargets 是 state.turn.legal_attack_targets：当前回合玩家此刻能打的人。
	//
	// 注意事项：它不是「存活玩家」的别名 —— 攻击规则要求命中射程内全体（歌仙与动物），
	// 因此代打必须按这份名单组候选，而不是猜。
	legalAttackTargets []string
}

// coreEvent 保留事件原文，只解析分发所需的可见性字段（README §7）。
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
	raw, err := b.handle(ctx, payload)
	if err != nil {
		return outcome{}, err
	}
	var parsed coreResponse
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return outcome{}, fmt.Errorf("room: decode core response: %w", err)
	}
	return buildOutcome(parsed)
}

// handle 调用 Core 并兜住 panic。
//
// 注意事项：Core 是进程内库调用，它的一次 panic 会带走整个 Server；这里必须
// recover 并转成 INTERNAL，而不是让进程退出。
func (b *coreBridge) handle(ctx context.Context, payload []byte) (raw []byte, err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			b.logger.Error("core panicked", zap.Any("panic", recovered))
			err = fmt.Errorf("room: core panicked: %v", recovered)
		}
	}()
	return b.core.Handle(ctx, payload)
}

// legalActions 枚举某收件人此刻可以合法提交的全部 action，并编码成可直接下发的 JSON 数组。
//
// 参数：
//   - gameID string：对局 id。
//   - playerID string：收件玩家 id。
//
// 返回值：
//   - json.RawMessage：合法动作数组；枚举失败（对局不存在 / Core panic）时为空数组，
//     派发状态消息不因为这一项失败而中断。
//   - error：枚举失败的原因，供调用方记日志。
//
// 注意事项：与 handle 一样兜住 panic —— Core 是进程内库，它的一次 panic 会带走整个 Server。
func (b *coreBridge) legalActions(gameID, playerID string) (json.RawMessage, error) {
	actions, err := b.legal(gameID, playerID)
	if err != nil {
		return legalActionsEmpty, err
	}
	if len(actions) == 0 {
		return legalActionsEmpty, nil
	}

	encoded, err := json.Marshal(actions)
	if err != nil {
		return legalActionsEmpty, fmt.Errorf("room: marshal legal actions: %w", err)
	}
	return encoded, nil
}

// legal 调用 Core 的合法动作枚举并把 panic 转成错误。
func (b *coreBridge) legal(gameID, playerID string) (actions []tourankicore.LegalAction, err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			b.logger.Error("core panicked", zap.Any("panic", recovered))
			err = fmt.Errorf("room: core panicked: %v", recovered)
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
			Player string `json:"player"`
		}
		if err := json.Unmarshal(parsed.Pending, &pending); err != nil {
			return outcome{}, fmt.Errorf("room: decode pending: %w", err)
		}
		result.pendingTo = pending.Player
	}
	for _, raw := range parsed.Events {
		var header struct {
			Seq        int64    `json:"seq"`
			Visibility string   `json:"visibility"`
			To         []string `json:"to"`
		}
		if err := json.Unmarshal(raw, &header); err != nil {
			return outcome{}, fmt.Errorf("room: decode event: %w", err)
		}
		result.events = append(result.events, coreEvent{
			seq:        header.Seq,
			visibility: header.Visibility,
			to:         header.To,
			raw:        raw,
		})
	}
	if !isJSONNull(parsed.State) {
		var state struct {
			Phase  string          `json:"phase"`
			Result json.RawMessage `json:"result"`
			Round  int             `json:"round"`
			Turn   struct {
				Player             string   `json:"player"`
				Step               string   `json:"step"`
				LegalAttackTargets []string `json:"legal_attack_targets"`
			} `json:"turn"`
			Players []struct {
				ID    string `json:"id"`
				Alive bool   `json:"alive"`
			} `json:"players"`
		}
		if err := json.Unmarshal(parsed.State, &state); err != nil {
			return outcome{}, fmt.Errorf("room: decode state: %w", err)
		}
		result.finished = state.Phase == "finished" || !isJSONNull(state.Result)
		result.turnPlayer = state.Turn.Player
		result.turnStep = state.Turn.Step
		result.round = state.Round
		result.legalAttackTargets = append(result.legalAttackTargets[:0], state.Turn.LegalAttackTargets...)
	}
	return result, nil
}

// isJSONNull 判断一段原始 JSON 是否缺失或为 null。
func isJSONNull(raw json.RawMessage) bool {
	trimmed := bytes.TrimSpace(raw)
	return len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null"))
}
