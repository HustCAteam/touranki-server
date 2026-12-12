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
