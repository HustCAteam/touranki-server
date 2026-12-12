package room

import (
	"context"
	"encoding/json"
	"slices"
	"testing"
	"time"

	core "touranki-core"
	"touranki-server/internal/api"
)

func TestOfflinePreservesRemainingTime(t *testing.T) {
	f := newTimerFixture(t, 2)
	id := f.turnOwner(t)
	f.clock.Advance(11 * time.Second)
	f.sessions.SetOnline(id, false)
	f.manager.PresenceChanged(id)
	if f.room(t).TurnDeadline != nil {
		t.Fatal("offline deadline")
	}
	f.tick(45 * time.Second)
	f.sessions.SetOnline(id, true)
	f.manager.PresenceChanged(id)
	if got := f.room(t).TurnDeadline; got == nil || got.Sub(f.clock.Now()) != 19*time.Second {
		t.Fatalf("deadline after reconnect: %v", got)
	}
	mark := f.sink.window()
	f.tick(19*time.Second - time.Nanosecond)
	if f.stateDeliveries(mark, id) != 0 {
		t.Fatal("early automatic action")
	}
	f.tick(time.Nanosecond)
	if f.stateDeliveries(mark, id) != 1 {
		t.Fatal("missed resumed deadline")
	}
}

func TestReconnectUsesRegistrationTime(t *testing.T) {
	for _, tc := range []struct {
		name            string
		offline         time.Duration
		delayDisconnect bool
		late            bool
	}{
		{"before-grace", defaultDisconnectGrace - time.Nanosecond, false, false},
		{"both-notifications-delayed", defaultDisconnectGrace - time.Nanosecond, true, false},
		{"at-grace", defaultDisconnectGrace, false, true},
		{"after-grace", defaultDisconnectGrace + time.Nanosecond, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newTimerFixture(t, 2)
			id := f.turnOwner(t)
			r, err := f.manager.lookup(f.roomID)
			if err != nil {
				t.Fatal(err)
			}
			f.clock.Advance(11 * time.Second)
			// 模拟 Hub 已写入会话表，房间锁却迟迟没有交还。断线通知也可能积压。
			r.mu.Lock()
			f.sessions.SetOnline(id, false)
			if !tc.delayDisconnect {
				r.mu.Unlock()
				f.clock.Advance(3 * time.Second)
				f.manager.PresenceChanged(id)
				r.mu.Lock()
				tc.offline -= 3 * time.Second
			}
			reconnected := f.clock.Advance(tc.offline)
			f.sessions.SetOnline(id, true)
			f.clock.Advance(5 * time.Second)
			f.sessions.SetOnline(id, true) // 在线顶号不得刷新重连时间。
			r.mu.Unlock()

			f.manager.PresenceChanged(id)
			snapshot := f.room(t)
			if tc.late {
				if snapshot.Phase != api.PhaseFinished || snapshot.Result == nil || snapshot.Result.Cause != "disconnect" || snapshot.Result.Conceder != id {
					t.Fatalf("逾期重连未结算：%+v", snapshot)
				}
				return
			}
			want := reconnected.Add(19 * time.Second)
			if snapshot.Phase != api.PhaseRunning || snapshot.TurnDeadline == nil || !snapshot.TurnDeadline.Equal(want) {
				t.Fatalf("重连后时限应为 %v，实际 %+v", want, snapshot)
			}
			mark := f.sink.window()
			f.tick(want.Sub(f.clock.Now()) - time.Nanosecond)
			if f.stateDeliveries(mark, id) != 0 {
				t.Fatal("重连后的剩余时间被缩短")
			}
			f.tick(time.Nanosecond)
			if f.stateDeliveries(mark, id) != 1 {
				t.Fatal("重连等待房间锁的时间未计入时限")
			}
		})
	}
}

func TestLeaveAtDecisionWindow(t *testing.T) {
	for _, tc := range []struct {
		name                  string
		future, prompt, timed bool
	}{
		{"current", false, false, false},
		{"current-prompt", false, true, false},
		{"future", true, false, false},
		{"future-prompt", true, true, false},
		{"timed-current", false, false, true},
		{"timed-future-prompt", true, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t, 3, `{"mode":"basic"}`)
			host, leaver := f.players[0].PlayerID, f.players[1].PlayerID
			next := schedulerWindow{owner: leaver, start: true}
			if tc.prompt {
				next = schedulerWindow{owner: host, pending: leaver}
			}
			windows := []schedulerWindow{next}
			if tc.future {
				windows = []schedulerWindow{{owner: host, start: true}, next}
			}
			f.manager.bridge.core = &schedulerCore{windows: windows}
			if !tc.timed {
				f.manager.turnTimeout = 0
			}
			if _, err := f.manager.Start(f.roomID, host); err != nil {
				t.Fatal(err)
			}
			mark := f.sink.window()
			snapshot, err := f.manager.Leave(f.roomID, leaver)
			if err != nil {
				t.Fatal(err)
			}
			if tc.future {
				if snapshot.Phase != api.PhaseRunning || snapshot.TurnPlayer != host {
					t.Fatalf("未轮到离席者即结算：%+v", snapshot)
				}
				f.clock.Advance(defaultDisconnectGrace)
				f.playStep(t, host)
				snapshot = f.room(t)
			}
			if tc.timed {
				if snapshot.Phase != api.PhaseRunning || snapshot.TurnPlayer != leaver || snapshot.TurnDeadline != nil {
					t.Fatalf("未等待离席者的掉线宽限：%+v", snapshot)
				}
				f.tick(defaultDisconnectGrace - time.Nanosecond)
				if f.room(t).Phase != api.PhaseRunning {
					t.Fatal("宽限未到即结算")
				}
				f.tick(time.Nanosecond)
				snapshot = f.room(t)
			}
			if snapshot.Phase != api.PhaseFinished || snapshot.Result == nil || snapshot.Result.Cause != "disconnect" || snapshot.Result.Conceder != leaver {
				t.Fatalf("离席者未按掉线认输：%+v", snapshot)
			}
			terminal := 0
			for _, msg := range f.sink.forPlayer(mark, host) {
				if msg.message.Type == api.MsgRoom && msg.message.Room.Phase == api.PhaseFinished {
					terminal++
				}
			}
			if terminal != 1 {
				t.Fatalf("终局房间通知 %d 次", terminal)
			}
		})
	}
}

func TestUntimedDisconnectCanResume(t *testing.T) {
	f := newFixture(t, 3, `{"mode":"basic"}`)
	f.manager.turnTimeout = 0
	if _, err := f.manager.Start(f.roomID, f.players[0].PlayerID); err != nil {
		t.Fatal(err)
	}
	actor := f.turnOwner(t)
	f.sessions.SetOnline(actor, false)
	f.manager.PresenceChanged(actor)
	f.tick(defaultDisconnectGrace + time.Second)
	if snapshot := f.room(t); snapshot.Phase != api.PhaseRunning || snapshot.TurnPlayer != actor || snapshot.TurnDeadline != nil {
		t.Fatalf("无计时房误判普通断线：%+v", snapshot)
	}
	f.sessions.SetOnline(actor, true)
	f.manager.PresenceChanged(actor)
	mark := f.sink.window()
	f.playStep(t, actor)
	if f.stateDeliveries(mark, actor) != 1 {
		t.Fatal("重连后不能继续操作")
	}
}

func TestConnectionAndSettlementGateActions(t *testing.T) {
	f := newTimerFixture(t, 2)
	actor, action, _ := f.nextAction(t)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	mark := f.sink.window()
	if err := f.manager.Action(ctx, f.roomID, actor, "stale", action, f.sink.reply(actor)); err != nil || f.sink.window() != mark {
		t.Fatalf("replaced connection dispatched action: %v", err)
	}
	r, err := f.manager.lookup(f.roomID)
	if err != nil {
		t.Fatal(err)
	}
	f.manager.concede(r, actor, "timeout")
	mark = f.sink.window()
	if err := f.manager.Action(t.Context(), f.roomID, actor, "late", action, f.sink.reply(actor)); err != nil {
		t.Fatal(err)
	}
	messages := f.sink.since(mark)
	if len(messages) != 1 || messages[0].message.RequestID != "late" || messages[0].message.Error == nil || messages[0].message.Error.Code != api.CodeForbidden {
		t.Fatalf("action after concession: %+v", messages)
	}
}

type measuredCore struct {
	*core.Core
	owners  []string
	cursors []int64
}

func (c *measuredCore) LegalActions(id, player string) ([]core.LegalAction, error) {
	c.owners = append(c.owners, player)
	return c.Core.LegalActions(id, player)
}
func (c *measuredCore) Handle(ctx context.Context, data []byte) ([]byte, error) {
	var req struct {
		Action struct {
			Type  string `json:"type"`
			Since *int64 `json:"since_seq"`
		} `json:"action"`
	}
	if err := json.Unmarshal(data, &req); err != nil {
		return nil, err
	}
	if req.Action.Type == "state" {
		if req.Action.Since == nil {
			return nil, context.Canceled
		}
		c.cursors = append(c.cursors, *req.Action.Since)
	}
	return c.Core.Handle(ctx, data)
}

func TestAuthorityCacheAndSyncCursor(t *testing.T) {
	f := newFixture(t, 3, `{"mode":"basic"}`)
	engine := &measuredCore{Core: f.manager.bridge.core.(*core.Core)}
	f.manager.bridge.core = engine
	if _, err := f.manager.Start(f.roomID, f.players[0].PlayerID); err != nil {
		t.Fatal(err)
	}
	actor := f.turnOwner(t)
	state, err := f.manager.State(f.roomID, actor, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(state.Events) != 0 {
		t.Fatal("uncursored state returned history")
	}
	for _, p := range f.players {
		mark := f.sink.window()
		if err := f.manager.Sync(t.Context(), f.roomID, p.PlayerID, new(int64(-1)), f.sink.reply(p.PlayerID)); err != nil {
			t.Fatal(err)
		}
		got := f.sink.since(mark)
		if len(got) != 2 || got[0].message.Type != api.MsgState || got[1].message.Type != api.MsgEvents || *got[0].message.Seq != *got[1].message.Seq || len(got[1].message.Events) == 0 {
			t.Fatalf("sync order: %s", firstTypes(got))
		}
		if (string(got[0].message.LegalActions) != "[]") != (p.PlayerID == actor) {
			t.Fatalf("legal actions crossed seats: %s", got[0].raw)
		}
	}
	if !slices.Equal(engine.owners, []string{actor}) || !slices.Equal(engine.cursors, []int64{state.Seq, -1, -1, -1}) {
		t.Fatalf("cache: %v cursors: %v", engine.owners, engine.cursors)
	}
	f.tick(defaultTurnTimeout)
	if len(engine.owners) != 2 || engine.owners[1] != f.turnOwner(t) {
		t.Fatalf("timeout did not reuse cached actions or invalidate on commit: %v", engine.owners)
	}
}
