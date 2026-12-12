package room

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"touranki-server/internal/api"
)

// 本文件覆盖「按收件人切分」这条核心契约（docs/server.md）：Core 的广播响应里带着每个
// 玩家的私牌，分发必须只把本人那份交给本人。

func TestMessagesForKeepsPrivateViewsApart(t *testing.T) {
	result := outcome{
		seq:   3,
		ok:    true,
		state: json.RawMessage(`{"phase":"running"}`),
		views: map[string]coreView{
			"p-1": {Private: json.RawMessage(`{"role_card":{"id":"cirno"}}`)},
			"p-2": {Private: json.RawMessage(`{"role_card":{"id":"marisa"}}`)},
		},
		pending:   json.RawMessage(`{"prompt_id":"pr-1","player":"p-2","kind":"choose_place"}`),
		pendingTo: "p-2",
	}

	for viewer, want := range map[string]string{
		"p-1": `{"role_card":{"id":"cirno"}}`,
		"p-2": `{"role_card":{"id":"marisa"}}`,
	} {
		messages := messagesFor(result, viewer)
		if len(messages) != 1 {
			t.Fatalf("viewer %s: expected 1 message, got %d", viewer, len(messages))
		}
		got := string(messages[0].Private)
		if got != want {
			t.Errorf("viewer %s: private = %s, want %s", viewer, got, want)
		}
		if strings.Contains(got, "marisa") && viewer != "p-2" {
			t.Errorf("viewer %s received p-2's role card", viewer)
		}
	}
}

func TestMessagesForRoutesPendingToItsOwnerOnly(t *testing.T) {
	result := outcome{
		seq:       4,
		ok:        true,
		state:     json.RawMessage(`{"phase":"running"}`),
		views:     map[string]coreView{"p-1": {}, "p-2": {}},
		pending:   json.RawMessage(`{"prompt_id":"pr-2","player":"p-2"}`),
		pendingTo: "p-2",
	}

	owner := messagesFor(result, "p-2")[0]
	if string(owner.Pending) != string(result.pending) {
		t.Errorf("pending owner did not receive the prompt: %s", string(owner.Pending))
	}
	other := messagesFor(result, "p-1")[0]
	if other.Pending != nil {
		t.Errorf("non-owner received a pending prompt: %s", string(other.Pending))
	}
	// 没有 pending 时，两者都必须是 null（前端依赖该字段存在）。
	none := messagesFor(outcome{seq: 5, ok: true, views: map[string]coreView{}}, "p-1")[0]
	encoded, err := json.Marshal(none)
	if err != nil {
		t.Fatalf("marshal state message: %v", err)
	}
	if !strings.Contains(string(encoded), `"pending":null`) || !strings.Contains(string(encoded), `"private":null`) {
		t.Errorf("absent private/pending must serialize as null, got %s", string(encoded))
	}
}

func TestEventsForFiltersPrivateEvents(t *testing.T) {
	result := outcome{
		seq: 6,
		ok:  true,
		events: []coreEvent{
			{seq: 1, visibility: "public", raw: json.RawMessage(`{"seq":1,"type":"game_started","visibility":"public"}`)},
			{seq: 6, visibility: "public", raw: json.RawMessage(`{"seq":6,"type":"move","visibility":"public"}`)},
			{seq: 6, visibility: "private", to: []string{"p-1", "p-3"}, raw: json.RawMessage(`{"seq":6,"type":"klein_drawn","visibility":"private","to":["p-1","p-3"]}`)},
			{seq: 6, visibility: "private", to: []string{"p-2"}, raw: json.RawMessage(`{"seq":6,"type":"klein_drawn","visibility":"private","to":["p-2"]}`)},
		},
	}

	messages := messagesFor(result, "p-1")
	if len(messages) != 1 || messages[0].Type != api.MsgState {
		t.Fatal("live state and events must be delivered atomically")
	}
	visibleToFirst := string(messages[0].Events)
	if strings.Contains(visibleToFirst, `"type":"game_started"`) {
		t.Errorf("live action replayed older history: %s", visibleToFirst)
	}
	if history := string(eventsFor(result, "p-1", 0)); !strings.Contains(history, `"type":"game_started"`) {
		t.Errorf("snapshot history lost earlier events: %s", history)
	}
	if !strings.Contains(visibleToFirst, `"type":"move"`) {
		t.Errorf("public event missing for p-1: %s", visibleToFirst)
	}
	if !strings.Contains(visibleToFirst, `"to":["p-1","p-3"]`) {
		t.Errorf("p-1 should see the event addressed to it: %s", visibleToFirst)
	}
	if strings.Contains(visibleToFirst, `"to":["p-2"]`) {
		t.Errorf("p-1 saw p-2's private event: %s", visibleToFirst)
	}
	if events := eventsFor(outcome{ok: true}, "p-1", 0); events != nil {
		t.Errorf("no events must yield nil (省略字段), got %s", string(events))
	}
}

func TestEventsForUsesOriginalBatchIndexAfterFiltering(t *testing.T) {
	result := outcome{
		events: []coreEvent{
			{seq: 4, visibility: "public", raw: json.RawMessage(`{"type":"move"}`)},
			{seq: 5, visibility: "private", to: []string{"p-2"}, raw: json.RawMessage(`{"type":"revealed"}`)},
			{seq: 5, visibility: "public", raw: json.RawMessage(`{"type":"klein_resolved"}`)},
			{seq: 5, visibility: "public", raw: json.RawMessage(`{"type":"damage"}`)},
		},
		views: map[string]coreView{
			"p-1": {EventOverrides: map[int]json.RawMessage{
				0: json.RawMessage(`{"type":"stale"}`),
				1: json.RawMessage(`{"type":"hidden"}`),
				2: json.RawMessage(`{"type":"klein_resolved","data":{"card_id":"kleinji_a1"}}`),
			}},
		},
	}
	const want = `[{"type":"klein_resolved","data":{"card_id":"kleinji_a1"}},{"type":"damage"}]`
	if got := eventsFor(result, "p-1", 5); string(got) != want {
		t.Errorf("filtered events = %s, want %s", got, want)
	}
}

// 使用 Core 的 s09 发牌与移动序列，覆盖实时广播、单人重连和认输后的全视图重放。
func TestKleinDeclarationPrivacyAcrossPushAndReplay(t *testing.T) {
	f := newFixture(t, 3, `{"mode":"normal","abilities":true}`)
	created, apiErr := f.manager.lookup(f.roomID)
	if apiErr != nil {
		t.Fatal(apiErr)
	}
	seed := int64(6025)
	created.mu.Lock()
	created.seed = &seed
	created.mu.Unlock()
	receiver, giver, other := f.players[0].PlayerID, f.players[1].PlayerID, f.players[2].PlayerID
	if _, apiErr := f.manager.Start(f.roomID, receiver); apiErr != nil {
		t.Fatal(apiErr)
	}

	start := f.sink.window()
	var resolution int
	for i, step := range []struct{ actor, action string }{
		{giver, `{"type":"move","mode":"dice"}`},
		{giver, `{"type":"area","place":"kleinji"}`},
		{giver, `{"type":"play_card","card":"kleinji_a1"}`},
		{giver, fmt.Sprintf(`{"type":"respond","prompt_id":"pr-1","value":%q}`, receiver)},
		{receiver, `{"type":"respond","prompt_id":"pr-2","value":"obey"}`},
	} {
		resolution = f.sink.window()
		if apiErr := f.manager.Action(t.Context(), f.roomID, step.actor, fmt.Sprintf("r-%d", i), json.RawMessage(step.action), f.sink.reply(step.actor)); apiErr != nil {
			t.Fatalf("%s: %v", step.action, apiErr)
		}
	}
	check := func(viewer, raw string, events, private json.RawMessage) {
		t.Helper()
		if strings.Contains(raw, `"event_overrides"`) || (viewer == other && strings.Contains(raw, "kleinji_a1")) {
			t.Fatalf("private event data leaked to %s: %s", viewer, raw)
		}
		var batch []struct {
			Type string `json:"type"`
			Data struct {
				Player    string `json:"player"`
				Direction string `json:"direction"`
				CardID    string `json:"card_id"`
			} `json:"data"`
		}
		if err := json.Unmarshal(events, &batch); err != nil {
			t.Fatalf("%s: decode events: %v", viewer, err)
		}
		wantCard := "kleinji_a1"
		if viewer == other {
			wantCard = ""
		} else if !strings.Contains(string(private), `"card_id":"kleinji_a1"`) {
			t.Errorf("%s: missing private memory: %s", viewer, private)
		}
		count := 0
		for _, event := range batch {
			if event.Type == "klein_resolved" {
				count++
				if event.Data.Player != receiver || event.Data.Direction != "obey" || event.Data.CardID != wantCard {
					t.Errorf("%s: incorrect declaration: %+v", viewer, event.Data)
				}
			}
		}
		if count != 1 {
			t.Errorf("%s: got %d declarations, want one: %s", viewer, count, events)
		}
	}
	for _, message := range f.sink.forPlayer(start, other) {
		if strings.Contains(message.raw, "kleinji_a1") {
			t.Fatalf("bystander saw a private card: %s", message.raw)
		}
	}
	for _, player := range f.players {
		pushed := stateMessages(f.sink.since(resolution), player.PlayerID)
		if len(pushed) != 1 {
			t.Fatalf("%s: expected one resolution state, got %d", player.PlayerID, len(pushed))
		}
		check(player.PlayerID, pushed[0].raw, pushed[0].message.Events, pushed[0].message.Private)
	}
	replay := func() {
		t.Helper()
		since := int64(0)
		for _, player := range f.players {
			view, apiErr := f.manager.State(f.roomID, player.PlayerID, &since)
			if apiErr != nil {
				t.Fatal(apiErr)
			}
			raw, err := json.Marshal(view)
			if err != nil {
				t.Fatal(err)
			}
			check(player.PlayerID, string(raw), view.Events, view.Private)
		}
	}
	replay()
	f.manager.concede(created, giver, "disconnect")
	if f.room(t).Phase != api.PhaseFinished {
		t.Fatal("expected terminal replay after concession")
	}
	replay()
}

func TestMessagesForSkipsEverythingOnFailure(t *testing.T) {
	failed := outcome{seq: 7, ok: false, err: api.NewError("ILLEGAL_ACTION", "target is out of range")}
	if messages := messagesFor(failed, "p-1"); len(messages) != 0 {
		t.Fatalf("failed outcome must not produce state/events, got %d messages", len(messages))
	}
}

func TestRevealAllRolesBuildsPublicSettlementRoster(t *testing.T) {
	state := json.RawMessage(`{
		"phase":"running",
		"players":[
			{"id":"p-1","revealed":false,"role":null,"damage":2},
			{"id":"p-2","revealed":false,"role":null,"damage":4}
		]
	}`)
	views := map[string]coreView{
		"p-1": {Private: json.RawMessage(`{"role_card":{"id":"cirno","name":"琪露诺","camp":"yajiuma","hp":9,"win_condition":"secret one"}}`)},
		"p-2": {Private: json.RawMessage(`{"role_card":{"id":"marisa","name":"雾雨魔理沙","camp":"jiki","hp":12,"win_condition":"secret two"}}`)},
	}

	revealed := revealAllRoles(state, views)
	if strings.Contains(string(revealed), "secret one") || strings.Contains(string(revealed), "secret two") {
		t.Fatalf("settlement state leaked private win-condition text: %s", revealed)
	}
	var decoded struct {
		Players []struct {
			ID       string `json:"id"`
			Revealed bool   `json:"revealed"`
			HP       int    `json:"hp"`
			Role     struct {
				ID   string `json:"id"`
				Name string `json:"name"`
				Camp string `json:"camp"`
			} `json:"role"`
		} `json:"players"`
	}
	if err := json.Unmarshal(revealed, &decoded); err != nil {
		t.Fatalf("decode revealed state: %v", err)
	}
	if len(decoded.Players) != 2 {
		t.Fatalf("players = %d, want 2", len(decoded.Players))
	}
	for _, player := range decoded.Players {
		if !player.Revealed || player.Role.ID == "" || player.Role.Name == "" || player.Role.Camp == "" || player.HP <= 0 {
			t.Errorf("settlement player not fully revealed: %+v", player)
		}
	}
}
