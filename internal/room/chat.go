package room

import (
	"context"
	"strings"
	"time"
	"unicode"

	"touranki-server/internal/api"
)

const (
	chatHistorySize = 80
	chatMaxRunes    = 200
	chatBurst       = 5
	chatWindow      = 5 * time.Second
)

// chatLog 在首次发言时创建，随房间回收。房间锁串行化编号、历史补齐与实时投递。
type chatLog struct {
	lastID  int64
	entries [chatHistorySize]api.ChatMessage
	recent  []chatSend
	counts  map[string]int
}

type chatSend struct {
	playerID string
	at       time.Time
}

// 按成功发言的先后顺序逐条归还额度，不受展示历史覆盖或玩家离席影响。
func (log *chatLog) admit(playerID string, now time.Time) bool {
	for len(log.recent) > 0 && now.Sub(log.recent[0].at) >= chatWindow {
		id := log.recent[0].playerID
		log.recent[0] = chatSend{}
		log.recent = log.recent[1:]
		log.counts[id]--
		if log.counts[id] == 0 {
			delete(log.counts, id)
		}
	}
	if log.counts[playerID] >= chatBurst {
		return false
	}
	log.counts[playerID]++
	log.recent = append(log.recent, chatSend{playerID: playerID, at: now})
	return true
}

func (log *chatLog) history() []api.ChatMessage {
	if log == nil {
		return []api.ChatMessage{}
	}
	start := max(0, log.lastID-chatHistorySize)
	messages := make([]api.ChatMessage, log.lastID-start)
	for i := range messages {
		messages[i] = log.entries[(start+int64(i))%chatHistorySize]
	}
	return messages
}

func chatText(raw string) (string, *api.Error) {
	text := strings.TrimSpace(raw)
	if text == "" {
		return "", api.NewError(api.CodeBadMessage, "公屏消息不能为空")
	}
	n := 0
	for _, r := range text {
		n++
		if n > chatMaxRunes {
			return "", api.NewError(api.CodeBadMessage, "公屏消息最多 200 个字符")
		}
		if unicode.IsControl(r) || unicode.Is(unicode.Bidi_Control, r) || r == '\u2028' || r == '\u2029' || r == '\u200b' || r == '\ufeff' {
			return "", api.NewError(api.CodeBadMessage, "公屏消息不能包含换行或控制字符")
		}
	}
	if len(text) != len(raw) {
		// 避免短消息的历史记录一直引用最多 1 MiB 的空白填充。
		text = strings.Clone(text)
	}
	return text, nil
}

// Chat 只接受已鉴权连接的 chat 和 chat_sync。房间由当前成员身份确定，客户端
// room_id 仅用于拒绝换房前的迟到请求。公屏不经过 Core，也不修改任何计时状态。
func (m *Manager) Chat(ctx context.Context, playerID string, msg api.ClientMessage, reply func(api.ServerMessage) bool) *api.Error {
	r, sender := m.lockMember(playerID)
	if r == nil {
		return api.NewError(api.CodeNotInRoom, "尚未加入任何房间")
	}
	defer r.mu.Unlock()
	if ctx.Err() != nil {
		return nil
	}
	if msg.RoomID != r.id {
		return api.NewError(api.CodeNotInRoom, "公屏请求与当前房间不符")
	}
	if msg.Type == api.MsgChatSync {
		reply(api.ServerMessage{Type: api.MsgChat, ChatBatch: &api.ChatBatch{RoomID: r.id, Messages: r.chat.history()}})
		return nil
	}
	if strings.TrimSpace(msg.RequestID) == "" {
		return api.NewError(api.CodeBadMessage, "公屏发言缺少请求编号")
	}
	text, err := chatText(msg.Text)
	if err != nil {
		reply(responseMessage(msg.RequestID, false, err))
		return nil
	}
	now := m.now()
	if r.chat == nil {
		r.chat = &chatLog{counts: make(map[string]int)}
	}
	log := r.chat
	if !log.admit(playerID, now) {
		reply(responseMessage(msg.RequestID, false, api.NewError(api.CodeRateLimited, "发言过于频繁，请稍后再试")))
		return nil
	}
	entry := api.ChatMessage{ID: log.lastID + 1, PlayerID: sender.playerID, Name: sender.name, Text: text, SentAt: now.UTC()}
	log.entries[log.lastID%chatHistorySize] = entry
	log.lastID++
	reply(responseMessage(msg.RequestID, true, nil))
	push := api.ServerMessage{Type: api.MsgChat, ChatBatch: &api.ChatBatch{RoomID: r.id, Messages: []api.ChatMessage{entry}}}
	for i := range r.members {
		if p := &r.members[i]; !p.bot {
			m.deliver(p.playerID, push)
		}
	}
	return nil
}
