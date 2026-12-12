package room

import (
	"context"
	"time"

	"go.uber.org/zap"
	"touranki-server/internal/api"
)

const roomLifetime = 24 * time.Hour

// 取得房间锁才是操作的生效点。过期不可逆；单独持房间锁时先释放再按标准锁序回收。
func (m *Manager) lockLive(r *room, at time.Time) bool {
	r.mu.Lock()
	if !r.retired && at.Before(r.expiresAt) && m.now().Before(r.expiresAt) {
		return true
	}
	r.retired = true
	r.mu.Unlock()
	m.reap(r)
	return false
}

func (m *Manager) lockRoom(id string) (*room, *api.Error) {
	r, err := m.lookup(id)
	if err != nil || !m.lockLive(r, time.Time{}) {
		return nil, errRoomNotFound()
	}
	return r, nil
}

func (m *Manager) reap(r *room) {
	m.mu.Lock()
	r.mu.Lock()
	gameID := m.removeLocked(r, true)
	r.mu.Unlock()
	m.mu.Unlock()
	m.deleteGame(gameID)
}

// 持有 Manager.mu 和 r.mu。旧任务只可销毁原房间；连接在解除成员索引之前捕获。
func (m *Manager) removeLocked(r *room, expired bool) string {
	if m.rooms[r.id] != r {
		return ""
	}
	r.retired = true
	r.cancelStep()
	delete(m.rooms, r.id)
	m.sinkMu.RLock()
	for i := range r.members {
		member := &r.members[i]
		if member.bot || m.byPlayer[member.playerID] != r.id {
			continue
		}
		if expired && m.sink != nil {
			m.sink.Expire(member.playerID)
		}
		delete(m.byPlayer, member.playerID)
	}
	m.sinkMu.RUnlock()
	gameID := r.gameID
	r.gameID = ""
	r.members = nil
	r.chat = nil
	r.lastOutcome = outcome{}
	r.legal = legalCache{}
	r.deadline, r.offlineSince = time.Time{}, time.Time{}
	r.seed = nil
	r.result = nil
	r.ruleset = nil
	return gameID
}

// 创建/加入与旧索引失效在同一临界区；调用方解锁后才进入 Core。
func (m *Manager) prunePlayerLocked(playerID string) string {
	r := m.rooms[m.byPlayer[playerID]]
	if r == nil {
		return ""
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.retired || !m.now().Before(r.expiresAt) {
		return m.removeLocked(r, true)
	}
	return ""
}

func (m *Manager) deleteGame(id string) {
	if id == "" {
		return
	}
	if err := m.bridge.deleteGame(context.Background(), id); err != nil {
		m.logger.Error("game deletion failed", zap.String("game_id", id), zap.Error(err))
	}
}

func (r *room) finish(now time.Time) {
	r.phase = api.PhaseFinished
	r.endedAt = &now
	r.expiresAt = now.Add(roomLifetime)
	r.deadline, r.offlineSince = time.Time{}, time.Time{}
	r.cancelStep()
	r.legal = legalCache{}
}

func (m *Manager) roomPointers() []*room {
	m.mu.Lock()
	defer m.mu.Unlock()
	rooms := make([]*room, 0, len(m.rooms))
	for _, r := range m.rooms {
		rooms = append(rooms, r)
	}
	return rooms
}

// Tick 即使关闭了回合时限也回收所有阶段的过期房间，再推进仍存活的对局。
func (m *Manager) Tick(now time.Time) {
	rooms := m.roomPointers()
	active := rooms[:0]
	for _, r := range rooms {
		if !m.lockLive(r, now) {
			continue
		}
		if r.phase == api.PhaseRunning {
			active = append(active, r)
		}
		r.mu.Unlock()
	}
	for _, r := range active {
		m.tickRoom(r, now)
	}
}
