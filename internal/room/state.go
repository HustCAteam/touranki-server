package room

import (
	"context"
	"encoding/json"

	"go.uber.org/zap"
	core "touranki-core"
	"touranki-server/internal/api"
)

// 房间锁保护这一版投影；只缓存枚举成功的结果，编码延迟到需要下发时。
type legalCache struct {
	gameID, actor string
	seq           int64
	actions       []core.LegalAction
	raw           json.RawMessage
}

func (m *Manager) legalFor(r *room, actor string) ([]core.LegalAction, error) {
	if actor == "" || r.actor() != actor || r.uncertain {
		return nil, nil
	}
	c := &r.legal
	if c.actor != actor || c.gameID != r.gameID || c.seq != r.seq {
		actions, err := m.bridge.legal(r.gameID, actor)
		if err != nil {
			return nil, err
		}
		*c = legalCache{gameID: r.gameID, actor: actor, seq: r.seq, actions: actions}
	}
	return c.actions, nil
}
func (m *Manager) legalActionsFor(r *room, playerID string) json.RawMessage {
	actions, err := m.legalFor(r, playerID)
	if err != nil {
		m.logger.Warn("legal actions unavailable", zap.String("game_id", r.gameID), zap.Error(err))
		return legalActionsEmpty
	}
	if len(actions) == 0 {
		return legalActionsEmpty
	}
	if r.legal.raw == nil {
		raw, err := json.Marshal(actions)
		if err != nil {
			m.logger.Error("cannot encode legal actions", zap.Error(err))
			return legalActionsEmpty
		}
		r.legal.raw = raw
	}
	return r.legal.raw
}

func (m *Manager) query(r *room, viewer string, since int64) (outcome, *api.Error) {
	action, err := json.Marshal(struct {
		Type   string `json:"type"`
		Viewer string `json:"viewer,omitempty"`
		Since  int64  `json:"since_seq"`
	}{"state", viewer, since})
	if err != nil {
		return outcome{}, api.NewError(api.CodeInternal, "无法构造状态查询")
	}
	result, err := m.bridge.call(context.Background(), coreRequest{Protocol: api.CoreProtocol, RequestID: m.newID("c"), GameID: r.gameID, Action: action})
	if err != nil {
		return outcome{}, api.NewError(api.CodeInternal, "引擎暂时不可用")
	}
	if !result.ok {
		return outcome{}, result.err
	}
	return result, nil
}

// Sync 持同一房间锁读取并入队，避免较新的推送插入旧快照与补发事件之间。
func (m *Manager) Sync(ctx context.Context, roomID, playerID string, sinceSeq *int64, reply func(api.ServerMessage) bool) *api.Error {
	r, err := m.lockRoom(roomID)
	if err != nil {
		return err
	}
	defer r.mu.Unlock()
	if ctx.Err() != nil {
		return nil
	}
	s, err := m.stateLocked(r, playerID, sinceSeq)
	if err != nil {
		return err
	}
	if ctx.Err() == nil && reply(api.ServerMessage{Type: api.MsgState, Seq: &s.Seq, State: s.State, Private: s.Private, Pending: s.Pending, LegalActions: s.LegalActions, WaitingFor: s.WaitingFor}) && len(s.Events) > 0 {
		reply(api.ServerMessage{Type: api.MsgEvents, Seq: &s.Seq, Events: s.Events})
	}
	return nil
}
