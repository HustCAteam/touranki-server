package room

import (
	"context"
	"encoding/json"
	"time"

	"go.uber.org/zap"
	core "touranki-core"
	"touranki-server/internal/api"
)

func afterFunc(delay time.Duration, run func()) func() {
	t := time.AfterFunc(delay, run)
	return func() { t.Stop() }
}

// Close 禁止新任务；已开始的回调要么先交还房间锁，要么观察到失效的窗口。
func (m *Manager) Close() {
	m.closed.Store(true)
	for _, r := range m.roomPointers() {
		r.mu.Lock()
		r.cancelStep()
		r.mu.Unlock()
	}
}

// actor 是回答者；并不一定是正在进行的回合的拥有者。
func (r *room) actor() string {
	if r.phase != api.PhaseRunning {
		return ""
	}
	if r.lastOutcome.pendingTo != "" {
		return r.lastOutcome.pendingTo
	}
	return r.lastOutcome.turnPlayer
}

type decisionWindow struct {
	gameID, actor, promptID string
	seq                     int64
	turnNo, generation      uint64
	deadline                time.Time
}

func (r *room) window() decisionWindow {
	return decisionWindow{gameID: r.gameID, actor: r.actor(), promptID: r.lastOutcome.promptID, seq: r.seq, turnNo: r.turnNo, generation: r.generation, deadline: r.deadline}
}

func (r *room) cancelStep() {
	r.generation++
	if r.cancelBot != nil {
		r.cancelBot()
		r.cancelBot = nil
	}
}

func (m *Manager) current(r *room, w decisionWindow) bool {
	return !m.closed.Load() && !r.retired && !r.uncertain && r.phase == api.PhaseRunning && r.window() == w && m.now().Before(r.expiresAt)
}

func (m *Manager) scheduleBot(r *room) {
	if m.closed.Load() || r.cancelBot != nil || r.uncertain || !r.isBot(r.actor()) {
		return
	}
	r.generation++
	w := r.window()
	r.cancelBot = m.afterFunc(m.botActionDelay, func() {
		if !m.lockLive(r, time.Time{}) {
			return
		}
		defer r.mu.Unlock()
		if !m.current(r, w) {
			return
		}
		r.cancelBot = nil
		m.automate(r, w, core.Competitive)
	})
}

// 每次成功提交后统一发布新窗口。先按操作前的回合计罚，再观察本次 turn_started。
func (m *Manager) commit(r *room, result outcome, first bool, timeout string) {
	r.cancelStep()
	r.legal = legalCache{}
	r.uncertain = false
	r.seq = result.seq
	now := m.now()
	if result.finished {
		r.finish(now)
	} else if timeout != "" && r.turnNo != 0 && r.lastOutcome.turnPlayer == timeout {
		if member, ok := r.memberOf(timeout); ok && member.lastStrikeTurn != r.turnNo {
			member.lastStrikeTurn = r.turnNo
			member.timeouts++
			if member.timeouts >= m.timeoutStrikes {
				r.concede(timeout, "timeout", now)
			}
		}
	}
	r.observe(result)
	r.lastOutcome = result
	r.lastOutcome.events = nil
	r.deadline, r.offlineSince, r.remaining = time.Time{}, time.Time{}, 0
	if actor := r.actor(); actor != "" && !r.isBot(actor) && m.turnTimeout > 0 {
		r.deadline = now.Add(m.turnTimeout)
		m.updatePresence(r, now)
	}
	if first {
		m.pushRoom(r)
	}
	m.pushOutcome(r, result)
	if !first {
		m.pushRoom(r)
	}
	m.scheduleBot(r)
}

func (r *room) concede(playerID, cause string, now time.Time) {
	r.finish(now)
	r.result = &api.RoomResult{Reason: "conceded", Cause: cause, Conceder: playerID, At: now}
}

// 断线时不消耗剩余时限，也不允许重复断线刷新整段时限。
func (m *Manager) updatePresence(r *room, now time.Time) bool {
	actor := r.actor()
	if actor == "" || r.isBot(actor) || m.turnTimeout <= 0 {
		return false
	}
	_, seated := r.memberOf(actor)
	online := seated && (m.sessions == nil || m.sessions.IsOnline(actor))
	if !r.offlineSince.IsZero() {
		if !now.Before(r.offlineSince.Add(m.disconnectGrace)) {
			m.concedeLocked(r, actor, "disconnect", now)
			return true
		}
		if online {
			r.offlineSince = time.Time{}
			r.deadline = now.Add(r.remaining)
			r.remaining = 0
			return true
		}
	} else if !online {
		r.offlineSince = now
		r.remaining = max(0, r.deadline.Sub(now))
		r.deadline = time.Time{}
		return true
	}
	return false
}

func (m *Manager) tickRoom(r *room, now time.Time) {
	if m.closed.Load() || !m.lockLive(r, now) {
		return
	}
	defer r.mu.Unlock()
	if r.phase != api.PhaseRunning || m.closed.Load() {
		return
	}
	if r.uncertain {
		m.reconcile(r)
		return
	}
	if r.isBot(r.actor()) {
		m.scheduleBot(r)
		return
	}
	if m.updatePresence(r, now) {
		if r.phase == api.PhaseRunning {
			m.pushRoom(r)
		}
		return
	}
	if r.deadline.IsZero() || now.Before(r.deadline) {
		return
	}
	m.automate(r, r.window(), core.Conservative)
}

// 单一提交路径。只有明确的业务拒绝允许在同一个窗口换候选。
func (m *Manager) automate(r *room, w decisionWindow, mode core.AutomationMode) {
	actions, err := m.candidates(r, w.actor, mode)
	if err != nil {
		m.logger.Warn("automatic decision unavailable", zap.String("room_id", r.id), zap.Error(err))
	}
	for _, index := range actions.order {
		raw, err := json.Marshal(actions.legal[index])
		if err != nil {
			break
		}
		if !m.current(r, w) {
			return
		}
		if mode == core.Conservative && m.updatePresence(r, m.now()) {
			if r.phase == api.PhaseRunning {
				m.pushRoom(r)
			}
			return
		}
		if !m.applyLocked(context.Background(), r, w.actor, m.newID("c"), raw, nil) {
			return
		}
	}
	if !m.current(r, w) {
		return
	}
	// 失败不忙等、不记罚。bot 等待后续 Tick；真人顺延操作时限。
	r.legal = legalCache{}
	if mode == core.Conservative {
		r.deadline = m.now().Add(m.turnTimeout)
		m.pushRoom(r)
	}
}

// applyLocked 返回 true 仅表示 Core 明确拒绝，绝不把调用错误当作「没有落地」。
func (m *Manager) applyLocked(ctx context.Context, r *room, actor, requestID string, action json.RawMessage, reply func(api.ServerMessage) bool) bool {
	result, err := m.bridge.call(ctx, coreRequest{Protocol: api.CoreProtocol, RequestID: requestID, GameID: r.gameID, From: actor, Action: action})
	if err != nil {
		if reply != nil {
			reply(responseMessage(requestID, false, api.NewError(api.CodeInternal, "引擎暂时不可用")))
		}
		r.cancelStep()
		r.uncertain = true
		r.legal = legalCache{}
		m.reconcile(r)
		return false
	}
	if reply != nil {
		reply(responseMessage(requestID, result.ok, result.err))
	}
	if !result.ok {
		return true
	}
	timeout := ""
	if reply != nil {
		p, _ := r.memberOf(actor)
		p.timeouts = 0
	} else if !r.isBot(actor) {
		timeout = actor
	}
	m.commit(r, result, false, timeout)
	return false
}

func (m *Manager) reconcile(r *room) {
	result, err := m.query(r, "", r.seq)
	if err != nil || result.seq < r.seq {
		return
	}
	if result.seq > r.seq {
		m.commit(r, result, false, "")
		return
	}
	r.uncertain = false
	if !r.deadline.IsZero() {
		r.deadline = m.now().Add(m.turnTimeout)
		m.pushRoom(r)
	}
}
