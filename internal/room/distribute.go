package room

import (
	"bytes"
	"encoding/json"

	"touranki-server/internal/api"
)

// messagesFor 返回收件人 playerID 因本次 Core 结果应收到的消息（README §7）。
//
// 参数：
//   - o outcome：一次 Core 调用的结果摘要。
//   - playerID string：收件人；调用方必须保证它是对局成员。
//
// 返回值：
//   - []api.ServerMessage：该收件人能看到的 state / events 消息。
//
// 注意事项：这是全项目唯一决定「一条 Core 响应被切成几份」的函数。它只从
// o.views / o.pending / o.events 里挑选收件人自己的部分：
//   - state：公开状态对所有人相同；private 只取 views[playerID]；pending 只在该
//     收件人就是 pending.player 时给出（README §7）。
//   - events：public 事件广播；private 事件只在 to 含该收件人时给出。
//
// Core 的广播响应本身包含每个玩家的私牌，因此绝不能整包转发（README §7 V-4）。
func messagesFor(o outcome, playerID string) []api.ServerMessage {
	if !o.ok {
		return nil
	}
	seq := o.seq
	messages := []api.ServerMessage{{
		Type:    api.MsgState,
		Seq:     &seq,
		State:   o.state,
		Private: o.views[playerID].Private,
		Pending: pendingFor(o, playerID),
	}}
	if events := eventsFor(o, playerID); len(events) > 0 {
		messages = append(messages, api.ServerMessage{
			Type:   api.MsgEvents,
			Seq:    &seq,
			Events: events,
		})
	}
	return messages
}

// pendingFor 返回收件人应收到的 pending：只有待处理选择的归属者能看到完整内容。
func pendingFor(o outcome, playerID string) json.RawMessage {
	if o.pendingTo == "" || o.pendingTo != playerID {
		return nil
	}
	return o.pending
}

// eventsFor 过滤出收件人可见的事件，并保持 Core 给出的原始顺序与字段。
func eventsFor(o outcome, playerID string) json.RawMessage {
	var kept [][]byte
	for _, event := range o.events {
		if event.visibility == "public" || contains(event.to, playerID) {
			kept = append(kept, event.raw)
		}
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
