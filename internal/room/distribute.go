package room

import (
	"bytes"
	"encoding/json"

	"touranki-server/internal/api"
)

// messagesFor 返回收件人 playerID 因本次 Core 结果应收到的消息（docs/server.md）。
//
// 参数：
//   - o outcome：一次 Core 调用的结果摘要。
//   - playerID string：收件人；调用方必须保证它是对局成员。
//
// 返回值：
//   - []api.ServerMessage：含同一次动作状态与可见事件的原子 state 消息。
//
// 注意事项：这是全项目唯一决定「一条 Core 响应被切成几份」的函数。它只从
// o.views / o.pending / o.events 里挑选收件人自己的部分：
//   - state：公开状态对所有人相同；private 只取 views[playerID]；pending 只在该
//     收件人就是 pending.player 时给出（docs/server.md）。
//   - events：随 state 一起发送；public 事件广播，private 事件只在 to 含收件人时给出。
//
// Core 的广播响应本身包含每个玩家的私牌，因此绝不能整包转发（docs/server.md V-4）。
func messagesFor(o outcome, playerID string) []api.ServerMessage {
	if !o.ok {
		return nil
	}
	seq := o.seq
	return []api.ServerMessage{{
		Type:    api.MsgState,
		Seq:     &seq,
		State:   o.state,
		Private: o.views[playerID].Private,
		Pending: pendingFor(o, playerID),
		Events:  eventsFor(o, playerID, o.seq),
	}}
}

type settlementRoleCard struct {
	ID   string `json:"id"`
	Name string `json:"name"`
	Camp string `json:"camp"`
	HP   int    `json:"hp"`
}

// revealAllRoles 只在房间终局时使用：从每名玩家自己的私有视图取角色卡，
// 写回公共 players 投影。不会把能力状态、胜利条件或命莲寺记录混入公开状态。
func revealAllRoles(state json.RawMessage, views map[string]coreView) json.RawMessage {
	roles := make(map[string]settlementRoleCard, len(views))
	for playerID, view := range views {
		var private struct {
			RoleCard *settlementRoleCard `json:"role_card"`
		}
		if err := json.Unmarshal(view.Private, &private); err == nil && private.RoleCard != nil {
			roles[playerID] = *private.RoleCard
		}
	}
	if len(roles) == 0 {
		return state
	}

	var document map[string]json.RawMessage
	if err := json.Unmarshal(state, &document); err != nil {
		return state
	}
	var players []map[string]json.RawMessage
	if err := json.Unmarshal(document["players"], &players); err != nil {
		return state
	}
	for _, player := range players {
		var playerID string
		if err := json.Unmarshal(player["id"], &playerID); err != nil {
			continue
		}
		role, ok := roles[playerID]
		if !ok {
			continue
		}
		roleBrief, err := json.Marshal(struct {
			ID   string `json:"id"`
			Name string `json:"name"`
			Camp string `json:"camp"`
		}{ID: role.ID, Name: role.Name, Camp: role.Camp})
		if err != nil {
			return state
		}
		hp, err := json.Marshal(role.HP)
		if err != nil {
			return state
		}
		player["revealed"] = json.RawMessage("true")
		player["role"] = roleBrief
		player["hp"] = hp
	}
	encodedPlayers, err := json.Marshal(players)
	if err != nil {
		return state
	}
	document["players"] = encodedPlayers
	encoded, err := json.Marshal(document)
	if err != nil {
		return state
	}
	return encoded
}

// pendingFor 返回收件人应收到的 pending：只有待处理选择的归属者能看到完整内容。
func pendingFor(o outcome, playerID string) json.RawMessage {
	if o.pendingTo == "" || o.pendingTo != playerID {
		return nil
	}
	return o.pending
}

// eventsFor 先按原事件判断可见性，再用过滤前的批次下标取收件人专属版本。
func eventsFor(o outcome, playerID string, minSeq int64) json.RawMessage {
	overrides := o.views[playerID].EventOverrides
	var kept [][]byte
	for index, event := range o.events {
		if event.seq < minSeq || (event.visibility != "public" && !contains(event.to, playerID)) {
			continue
		}
		raw := event.raw
		if override, ok := overrides[index]; ok {
			raw = override
		}
		kept = append(kept, raw)
	}
	if len(kept) == 0 {
		return nil
	}
	return joinJSONArray(kept)
}

func joinJSONArray(items [][]byte) json.RawMessage {
	var buffer bytes.Buffer
	buffer.WriteByte('[')
	for index, item := range items {
		if index > 0 {
			buffer.WriteByte(',')
		}
		buffer.Write(item)
	}
	buffer.WriteByte(']')
	return buffer.Bytes()
}

func contains(values []string, target string) bool {
	for _, value := range values {
		if value == target {
			return true
		}
	}
	return false
}
