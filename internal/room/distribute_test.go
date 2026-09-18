package room

import (
	"encoding/json"
	"strings"
	"testing"

	"touranki-server/internal/api"
)

// 本文件覆盖「按收件人切分」这条核心契约（README §7）：Core 的广播响应里带着每个
// 玩家的私牌，分发必须只把本人那份交给本人。

func TestMessagesForKeepsPrivateViewsApart(t *testing.T) {
	result := outcome{
		seq:   3,
		ok:    true,
		state: json.RawMessage(`{"phase":"running"}`),
		views: map[string]coreView{
			"p-1": {Public: json.RawMessage(`{"phase":"running"}`), Private: json.RawMessage(`{"role_card":{"id":"cirno"}}`)},
			"p-2": {Public: json.RawMessage(`{"phase":"running"}`), Private: json.RawMessage(`{"role_card":{"id":"marisa"}}`)},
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
			{seq: 6, visibility: "public", raw: json.RawMessage(`{"seq":6,"type":"move","visibility":"public"}`)},
			{seq: 6, visibility: "private", to: []string{"p-1", "p-3"}, raw: json.RawMessage(`{"seq":6,"type":"klein_drawn","visibility":"private","to":["p-1","p-3"]}`)},
			{seq: 6, visibility: "private", to: []string{"p-2"}, raw: json.RawMessage(`{"seq":6,"type":"klein_drawn","visibility":"private","to":["p-2"]}`)},
		},
	}

	visibleToFirst := string(eventsFor(result, "p-1"))
	if !strings.Contains(visibleToFirst, `"type":"move"`) {
		t.Errorf("public event missing for p-1: %s", visibleToFirst)
	}
	if !strings.Contains(visibleToFirst, `"to":["p-1","p-3"]`) {
		t.Errorf("p-1 should see the event addressed to it: %s", visibleToFirst)
	}
	if strings.Contains(visibleToFirst, `"to":["p-2"]`) {
		t.Errorf("p-1 saw p-2's private event: %s", visibleToFirst)
	}
	if events := eventsFor(outcome{ok: true}, "p-1"); events != nil {
		t.Errorf("no events must yield nil (省略字段), got %s", string(events))
	}
}

func TestMessagesForSkipsEverythingOnFailure(t *testing.T) {
	failed := outcome{seq: 7, ok: false, err: api.NewError("ILLEGAL_ACTION", "target is out of range")}
	if messages := messagesFor(failed, "p-1"); len(messages) != 0 {
		t.Fatalf("failed outcome must not produce state/events, got %d messages", len(messages))
	}
}
