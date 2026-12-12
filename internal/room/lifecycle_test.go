package room

import (
	"context"
	"encoding/json"
	"sync"
	"testing"
	"time"

	tourankicore "touranki-core"

	"touranki-server/internal/api"
)

const retention = 24 * time.Hour

// 把阶段切换放在旧期限的最后 1ns，确保新期限确实从切换时刻起算。
func lifecycleFixture(t *testing.T, phase string) *fixture {
	t.Helper()
	f := newFixture(t, 3, `{"mode":"basic"}`)
	f.manager.turnTimeout = 0
	if phase != api.PhaseWaiting {
		f.clock.Advance(retention - time.Nanosecond)
		if _, err := f.manager.Start(f.roomID, f.players[0].PlayerID); err != nil {
			t.Fatal(err)
		}
	}
	if phase == api.PhaseFinished {
		f.clock.Advance(retention - time.Nanosecond)
		r, err := f.manager.lookup(f.roomID)
		if err != nil {
			t.Fatal(err)
		}
		f.manager.concede(r, f.players[1].PlayerID, "disconnect")
	}
	snapshot := f.room(t)
	if snapshot.Phase != phase || !snapshot.ExpiresAt.Equal(f.clock.Now().Add(retention)) || !snapshot.Seeded || snapshot.TurnDeadline != nil {
		t.Fatalf("unexpected %s room at %v: %+v", phase, f.clock.Now(), snapshot)
	}
	return f
}

func requireMissingRoom(t *testing.T, err *api.Error) {
	t.Helper()
	if err == nil || err.Code != api.CodeRoomNotFound {
		t.Fatalf("got %v, want ROOM_NOT_FOUND", err)
	}
}

// 直接查询 Core，不让房间索引的 404 掩盖尚未回收的对局。
func requireCoreGame(t *testing.T, m *Manager, gameID string, present bool) {
	t.Helper()
	result, err := m.bridge.call(t.Context(), coreRequest{
		Protocol: api.CoreProtocol, RequestID: "check-state", GameID: gameID,
		Action: json.RawMessage(`{"type":"state"}`),
	})
	if err != nil || result.ok != present || (!present && (result.err == nil || result.err.Code != "UNKNOWN_GAME")) {
		t.Fatalf("Core state for %q: ok=%v, error=%v, call error=%v; want present=%v", gameID, result.ok, result.err, err, present)
	}
}

func requireExpired(t *testing.T, f *fixture, players ...int) {
	t.Helper()
	f.sink.mu.Lock()
	defer f.sink.mu.Unlock()
	counts := make(map[string]int)
	for _, id := range f.sink.expired {
		counts[id]++
	}
	for _, index := range players {
		id := f.players[index].PlayerID
		if counts[id] != 1 {
			t.Errorf("expected one expiration for %s, got %v", id, f.sink.expired)
		}
	}
	if len(f.sink.expired) != len(players) {
		t.Errorf("unexpected expiration recipients: %v", f.sink.expired)
	}
}

func TestRoomExpirationBoundaries(t *testing.T) {
	for _, phase := range []string{api.PhaseWaiting, api.PhaseRunning, api.PhaseFinished} {
		for _, trigger := range []string{"state-at-deadline", "tick-after-deadline"} {
			t.Run(phase+"/"+trigger, func(t *testing.T) {
				f := lifecycleFixture(t, phase)
				m, host := f.manager, f.players[0].PlayerID
				before := f.room(t)
				f.tick(retention - time.Nanosecond)
				f.sessions.SetOnline(host, false)
				m.PresenceChanged(host)
				f.sessions.SetOnline(host, true)
				m.PresenceChanged(host)
				switch phase {
				case api.PhaseWaiting:
					if _, err := m.Ready(f.roomID, host, false); err != nil {
						t.Fatal(err)
					}
					if rooms := m.List(); len(rooms) != 1 || rooms[0].RoomID != f.roomID {
						t.Fatalf("room disappeared too soon: %v", rooms)
					}
				case api.PhaseRunning:
					actor := f.turnOwner(t)
					mark := f.sink.window()
					f.playStep(t, actor)
					if f.stateDeliveries(mark, actor) == 0 {
						t.Fatal("action 1ns before expiry did not advance play")
					}
				}
				state, err := m.State(f.roomID, host, nil)
				if err != nil || state.Room.Phase != phase || !state.Room.ExpiresAt.Equal(before.ExpiresAt) {
					t.Fatalf("activity changed lifetime: state=%+v error=%v", state, err)
				}
				requireExpired(t, f)
				mark := f.sink.window()
				if trigger == "state-at-deadline" {
					f.clock.Advance(time.Nanosecond)
					_, err = m.State(f.roomID, host, nil)
					requireMissingRoom(t, err)
				} else {
					f.tick(2 * time.Nanosecond)
				}
				requireExpired(t, f, 0, 1, 2)
				if before.GameID != nil {
					requireCoreGame(t, m, *before.GameID, false)
				}
				_, err = m.Snapshot(f.roomID)
				requireMissingRoom(t, err)
				for _, p := range f.players {
					if id, ok := m.RoomOf(p.PlayerID); ok {
						t.Errorf("%s still mapped to %s", p.PlayerID, id)
					}
				}
				f.tick(time.Second)
				requireExpired(t, f, 0, 1, 2)
				if f.sink.window() != mark {
					t.Fatal("expiry published a room, action or settlement")
				}
			})
		}
	}
}

// 由真实 Core 通过玩家动作判胜，覆盖不同于 Server 认输的另一条终局路径。
func TestNaturalSettlementRetainedFromLastAction(t *testing.T) {
	f := lifecycleFixture(t, api.PhaseRunning)
	m := f.manager
	r, err := m.lookup(f.roomID)
	if err != nil {
		t.Fatal(err)
	}
	end := f.clock.Advance(retention - time.Nanosecond)
	for range 512 {
		snapshot := f.room(t)
		if snapshot.Phase == api.PhaseFinished {
			if snapshot.Result != nil || snapshot.FinishedAt == nil || !snapshot.FinishedAt.Equal(end) || !snapshot.ExpiresAt.Equal(end.Add(retention)) {
				t.Fatalf("natural settlement: %+v", snapshot)
			}
			f.clock.Advance(retention - time.Nanosecond)
			if _, err := m.State(f.roomID, f.players[0].PlayerID, nil); err != nil {
				t.Fatal(err)
			}
			f.tick(time.Nanosecond)
			requireExpired(t, f, 0, 1, 2)
			requireCoreGame(t, m, *snapshot.GameID, false)
			return
		}
		actor := snapshot.TurnPlayer
		r.mu.Lock()
		actions, rankErr := m.candidates(r, actor, tourankicore.Competitive)
		r.mu.Unlock()
		if rankErr != nil || len(actions.order) == 0 {
			t.Fatalf("no action for %s: %v", actor, rankErr)
		}
		action, marshalErr := json.Marshal(actions.legal[actions.order[0]])
		if marshalErr != nil {
			t.Fatal(marshalErr)
		}
		if err := m.Action(t.Context(), f.roomID, actor, m.newID("c"), action, f.sink.reply(actor)); err != nil {
			t.Fatal(err)
		}
	}
	t.Fatal("seeded game did not finish")
}

// 每个入口都必须是过期后第一次访问，不能依赖 Tick 或另一个入口先清理索引。
func TestRoomExpirationWithoutTick(t *testing.T) {
	for _, op := range []string{"snapshot", "list", "room-of", "presence", "join", "ready", "bots", "leave", "start", "action"} {
		t.Run(op, func(t *testing.T) {
			phase := api.PhaseWaiting
			if op == "action" {
				phase = api.PhaseRunning
			}
			f := lifecycleFixture(t, phase)
			m, id, host := f.manager, f.roomID, f.players[0].PlayerID
			var actor string
			var action json.RawMessage
			if op == "action" {
				actor, action, _ = f.nextAction(t)
			}
			mark := f.sink.window()
			f.clock.Advance(retention)
			var err *api.Error
			switch op {
			case "snapshot":
				_, err = m.Snapshot(id)
			case "list":
				if len(m.List()) != 0 {
					t.Fatal("expired room in lobby")
				}
			case "room-of":
				if _, ok := m.RoomOf(host); ok {
					t.Fatal("expired membership")
				}
			case "presence":
				m.PresenceChanged(host)
			case "join":
				_, err = m.Join(id, host)
			case "ready":
				_, err = m.Ready(id, host, false)
			case "bots":
				_, err = m.SetBots(id, host, 0)
			case "leave":
				_, err = m.Leave(id, host)
			case "start":
				_, err = m.Start(id, host)
			case "action":
				err = m.Action(t.Context(), id, actor, "too-late", action, f.sink.reply(actor))
			}
			if op != "list" && op != "room-of" && op != "presence" {
				requireMissingRoom(t, err)
			}
			requireExpired(t, f, 0, 1, 2)
			if f.sink.window() != mark {
				t.Fatal("expired room delivered messages")
			}
		})
	}
}

func TestLastHumanLeaveRetiresRoomButDisconnectDoesNot(t *testing.T) {
	for _, phase := range []string{api.PhaseWaiting, api.PhaseRunning, api.PhaseFinished} {
		t.Run(phase, func(t *testing.T) {
			f := lifecycleFixture(t, phase)
			m, host := f.manager, f.players[0].PlayerID
			if phase == api.PhaseRunning {
				// 保留行动者，避免主动离席触发无计时房的掉线认输。
				host = f.turnOwner(t)
			}
			for _, player := range f.players {
				if player.PlayerID == host {
					continue
				}
				if _, err := m.Leave(f.roomID, player.PlayerID); err != nil {
					t.Fatal(err)
				}
			}
			if phase == api.PhaseWaiting {
				if _, err := m.SetBots(f.roomID, host, 2); err != nil {
					t.Fatal(err)
				}
			}
			f.sessions.SetOnline(host, false)
			m.PresenceChanged(host)
			f.tick(time.Hour)
			snapshot := f.room(t)
			if id, ok := m.RoomOf(host); !ok || id != f.roomID || snapshot.Players[0].Online || snapshot.Phase != phase {
				t.Fatalf("disconnect lost membership: %+v", snapshot)
			}
			if snapshot.GameID != nil {
				requireCoreGame(t, m, *snapshot.GameID, true)
			}
			if _, err := m.Leave(f.roomID, host); err != nil {
				t.Fatal(err)
			}
			_, err := m.Snapshot(f.roomID)
			requireMissingRoom(t, err)
			if snapshot.GameID != nil {
				requireCoreGame(t, m, *snapshot.GameID, false)
			}
			if _, err := m.Create(host, "新房", 3, true, nil, nil); err != nil {
				t.Fatal(err)
			}
			requireExpired(t, f)
		})
	}
}

func TestExpiredMembershipDoesNotBlockCreateOrPrivateJoin(t *testing.T) {
	for _, op := range []string{"create", "join"} {
		t.Run(op, func(t *testing.T) {
			f := lifecycleFixture(t, api.PhaseRunning)
			m, host, guest := f.manager, f.players[0].PlayerID, f.players[1].PlayerID
			if _, err := m.Leave(f.roomID, host); err != nil {
				t.Fatal(err)
			}
			f.clock.Advance(time.Hour)
			invite, err := m.Create(host, "邀请房", 3, false, nil, nil)
			if err != nil || invite.Seeded || len(m.List()) != 0 {
				t.Fatalf("private room: %+v, %v", invite, err)
			}
			f.clock.Advance(retention - time.Hour)
			var next *api.Room
			if op == "create" {
				next, err = m.Create(guest, "新房", 3, true, nil, nil)
			} else {
				next, err = m.Join(invite.RoomID, guest)
			}
			if err != nil {
				t.Fatal(err)
			}
			f.tick(time.Second)
			for player, want := range map[string]string{host: invite.RoomID, guest: next.RoomID} {
				if got, ok := m.RoomOf(player); !ok || got != want {
					t.Errorf("%s mapped to %q, want %q", player, got, want)
				}
			}
			requireExpired(t, f, 1, 2)
		})
	}
}

// 在真实 Core 的 create/start 边界插入故障，避免只检查 Manager 侧的 game_id。
type lifecycleCore struct {
	*tourankicore.Core
	fault  string
	clock  *testClock
	gameID string
	create []byte
}

func (c *lifecycleCore) Handle(ctx context.Context, payload []byte) ([]byte, error) {
	var req struct {
		GameID string `json:"game_id"`
		Action struct {
			Type string `json:"type"`
		} `json:"action"`
	}
	if err := json.Unmarshal(payload, &req); err != nil {
		return nil, err
	}
	switch req.Action.Type {
	case "create":
		c.gameID, c.create = req.GameID, payload
		if c.fault == "conflict" {
			// 另一调用者抢先使用了相同的 game_id。
			if _, err := c.Core.Handle(ctx, payload); err != nil {
				return nil, err
			}
		}
	case "start":
		if c.fault == "reject" {
			return c.Core.Handle(ctx, c.create) // 重复 create 产生真实的拒绝响应。
		}
	}
	raw, err := c.Core.Handle(ctx, payload)
	if req.Action.Type == "start" && c.fault == "panic" {
		panic("lost start response")
	}
	if c.fault == "expire-"+req.Action.Type {
		c.clock.Advance(time.Nanosecond)
	}
	return raw, err
}

func TestStartRollbackOnlyDeletesOwnedGame(t *testing.T) {
	for _, fault := range []string{"reject", "panic", "expire-create", "expire-start", "conflict"} {
		t.Run(fault, func(t *testing.T) {
			f := lifecycleFixture(t, api.PhaseWaiting)
			m, host := f.manager, f.players[0].PlayerID
			engine := &lifecycleCore{Core: m.bridge.core.(*tourankicore.Core), fault: fault, clock: f.clock}
			m.bridge.core = engine
			f.clock.Advance(retention - time.Nanosecond)
			mark := f.sink.window()
			_, err := m.Start(f.roomID, host)
			if err == nil || engine.gameID == "" || f.sink.window() != mark {
				t.Fatalf("failed start published a game or missed create: id=%q err=%v", engine.gameID, err)
			}
			requireCoreGame(t, m, engine.gameID, fault == "conflict")
			if fault == "expire-create" || fault == "expire-start" {
				requireMissingRoom(t, err)
				requireExpired(t, f, 0, 1, 2)
				return
			}
			if got := f.room(t); got.Phase != api.PhaseWaiting || got.GameID != nil || !got.ExpiresAt.Equal(f.clock.Now().Add(time.Nanosecond)) {
				t.Fatalf("failed start changed waiting room: %+v", got)
			}
			engine.fault = ""
			if _, err := m.Start(f.roomID, host); err != nil {
				t.Fatalf("retry: %v", err)
			}
		})
	}
}

func TestConcurrentRetirementAndReusedRoomID(t *testing.T) {
	f := lifecycleFixture(t, api.PhaseRunning)
	m, host := f.manager, f.players[0].PlayerID
	old, err := m.lookup(f.roomID)
	if err != nil {
		t.Fatal(err)
	}
	gameID := *f.room(t).GameID
	now := f.clock.Advance(retention)
	mark := f.sink.window()
	var wg sync.WaitGroup
	start := make(chan struct{})
	for _, access := range []func(){
		func() { m.Tick(now) }, func() { m.Tick(now) },
		func() { m.PresenceChanged(host) }, func() { m.RoomOf(host) },
		func() { m.State(f.roomID, host, nil) }, func() { m.Snapshot(f.roomID) },
		func() { m.concede(old, host, "timeout") },
	} {
		wg.Go(func() { <-start; access() })
	}
	close(start)
	wg.Wait()
	requireExpired(t, f, 0, 1, 2)
	requireCoreGame(t, m, gameID, false)
	if f.sink.window() != mark {
		t.Fatal("late callback published an outcome")
	}
	old.mu.Lock()
	retired := old.retired && len(old.lastOutcome.views) == 0 && len(old.lastOutcome.pending) == 0 && len(old.legal.actions) == 0
	old.mu.Unlock()
	if !retired {
		t.Fatal("old room still active or retaining private views")
	}
	// 模拟已取到房间指针的后台任务迟到；新房即使复用旧 id 也不受影响。
	newID := m.newID
	m.newID = func(prefix string) string {
		if prefix == "r" {
			m.newID = newID
			return f.roomID
		}
		return newID(prefix)
	}
	if _, err := m.Create(host, "新房", 3, true, nil, nil); err != nil {
		t.Fatal(err)
	}
	mark = f.sink.window()
	m.concede(old, host, "disconnect")
	m.reap(old)
	if id, ok := m.RoomOf(host); !ok || id != f.roomID || f.room(t).Name != "新房" || f.sink.window() != mark {
		t.Fatal("stale room callback affected replacement room")
	}
	requireExpired(t, f, 0, 1, 2)
}

func TestRoomAndBotIDsSkipCollisions(t *testing.T) {
	f := lifecycleFixture(t, api.PhaseWaiting)
	m, host := f.manager, f.players[0].PlayerID
	for _, p := range f.players[1:] {
		if _, err := m.Leave(f.roomID, p.PlayerID); err != nil {
			t.Fatal(err)
		}
	}
	ids := []string{f.roomID, "other", host, "bot-a", "bot-a", "bot-b"}
	m.newID = func(string) string {
		id := ids[0]
		ids = ids[1:]
		return id
	}
	other, err := m.Create(f.players[1].PlayerID, "第二间", 3, true, nil, nil)
	if err != nil || other.RoomID == f.roomID {
		t.Fatalf("room collision: %+v, %v", other, err)
	}
	withBots, err := m.SetBots(f.roomID, host, 2)
	if err != nil || len(withBots.Players) != 3 {
		t.Fatalf("set bots: %+v, %v", withBots, err)
	}
	seen := make(map[string]bool)
	for _, p := range withBots.Players {
		if seen[p.PlayerID] {
			t.Fatalf("duplicate seat identity %q", p.PlayerID)
		}
		seen[p.PlayerID] = true
	}
	f.tick(retention)
	requireExpired(t, f, 0, 1)
}
