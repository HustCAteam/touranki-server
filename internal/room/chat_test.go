package room

import (
	"context"
	"reflect"
	"strconv"
	"testing"
	"time"

	"touranki-server/internal/api"
)

func (f *fixture) chat(t *testing.T, player, text string) api.ServerMessage {
	t.Helper()
	msg := api.ClientMessage{Type: api.MsgChat, RoomID: f.roomID, RequestID: "send-" + text, Text: text}
	var response api.ServerMessage
	if err := f.manager.Chat(t.Context(), player, msg, func(m api.ServerMessage) bool {
		response = m
		return true
	}); err != nil {
		t.Fatal(err)
	}
	if response.Type != api.MsgResponse || response.RequestID != msg.RequestID || response.OK == nil {
		t.Fatalf("无效的发言回执：%+v", response)
	}
	return response
}

func (f *fixture) chatHistory(t *testing.T, player string) []api.ChatMessage {
	t.Helper()
	msg := api.ClientMessage{Type: api.MsgChatSync, RoomID: f.roomID}
	var response api.ServerMessage
	if err := f.manager.Chat(t.Context(), player, msg, func(m api.ServerMessage) bool {
		response = m
		return true
	}); err != nil {
		t.Fatal(err)
	}
	if response.Type != api.MsgChat || response.ChatBatch == nil || response.RoomID != f.roomID {
		t.Fatalf("无效的公屏历史：%+v", response)
	}
	return response.Messages
}

func TestChatAcrossPhasesPreservesPlayerViewsAndDeadline(t *testing.T) {
	f := newFixture(t, 3, `{"mode":"basic"}`)
	m := f.manager
	for i, phase := range []string{api.PhaseWaiting, api.PhaseRunning, api.PhaseFinished} {
		switch phase {
		case api.PhaseRunning:
			if _, err := m.Start(f.roomID, f.players[0].PlayerID); err != nil {
				t.Fatal(err)
			}
			f.clock.Advance(7 * time.Second)
		case api.PhaseFinished:
			r, err := m.lookup(f.roomID)
			if err != nil {
				t.Fatal(err)
			}
			m.concede(r, f.players[1].PlayerID, "disconnect")
		}
		room := f.room(t)
		if room.Phase != phase || (phase == api.PhaseRunning && room.TurnDeadline == nil) {
			t.Fatalf("未进入预期的 %s 阶段：%+v", phase, room)
		}
		sender := f.players[0].PlayerID
		if sender == room.TurnPlayer {
			sender = f.players[1].PlayerID
		}
		views := func() []*api.RoomState {
			var result []*api.RoomState
			since := int64(-1)
			for _, p := range f.players {
				view, err := m.State(f.roomID, p.PlayerID, &since)
				if err != nil {
					t.Fatal(err)
				}
				result = append(result, view)
			}
			return result
		}
		before, lobby := views(), m.List()
		mark := f.sink.window()
		if resp := f.chat(t, sender, phase); !*resp.OK {
			t.Fatalf("%s 阶段非行动者不能发言：%v", phase, resp.Error)
		}
		if history := f.chatHistory(t, sender); len(history) != i+1 || history[i].ID != int64(i+1) || history[i].Text != phase {
			t.Fatalf("跨阶段公屏记录错误：%+v", history)
		}
		for _, player := range f.players {
			got := f.sink.forPlayer(mark, player.PlayerID)
			if len(got) != 1 || got[0].message.Type != api.MsgChat || len(got[0].message.Messages) != 1 || got[0].message.Messages[0].PlayerID != sender {
				t.Fatalf("%s 阶段公屏投递错误：%+v", phase, got)
			}
		}
		if !reflect.DeepEqual(before, views()) || !reflect.DeepEqual(lobby, m.List()) {
			t.Fatalf("%s 阶段公屏改变了游戏视图、时限或大厅快照", phase)
		}
	}
}

func TestChatRateWindowSurvivesHistoryOverwriteAndSeatChange(t *testing.T) {
	f := newFixture(t, 3, `{}`)
	player := f.players[1].PlayerID
	send := func(id string, n int) {
		t.Helper()
		for i := range n {
			if resp := f.chat(t, id, strconv.Itoa(i)); !*resp.OK {
				t.Fatalf("%s 的第 %d 条发言失败：%v", id, i+1, resp.Error)
			}
		}
	}
	send(player, 1)
	f.clock.Advance(time.Second)
	send(player, 4)
	if _, err := f.manager.Leave(f.roomID, player); err != nil {
		t.Fatal(err)
	}

	other, err := f.manager.Create(player, "另一房间", 3, true, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	otherRoom := fixture{manager: f.manager, roomID: other.RoomID}
	if resp := otherRoom.chat(t, player, "另一房间"); !*resp.OK {
		t.Fatalf("不同房间不应共享额度：%v", resp.Error)
	}
	if _, err := f.manager.Leave(other.RoomID, player); err != nil {
		t.Fatal(err)
	}

	// 在同一时刻轮换空席，覆盖该玩家在原房间的全部展示记录。
	for i := 0; i < chatHistorySize; i += chatBurst {
		guest, err := f.sessions.Create("访客" + strconv.Itoa(i))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.manager.Join(f.roomID, guest.PlayerID); err != nil {
			t.Fatal(err)
		}
		send(guest.PlayerID, chatBurst)
		if _, err := f.manager.Leave(f.roomID, guest.PlayerID); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := f.manager.Join(f.roomID, player); err != nil {
		t.Fatal(err)
	}
	if history := f.chatHistory(t, player); len(history) != chatHistorySize || history[0].ID <= 5 {
		t.Fatal("原发言未被展示历史覆盖")
	}
	f.clock.Advance(4*time.Second - time.Nanosecond)
	if resp := f.chat(t, player, "换席后"); *resp.OK || resp.Error == nil || resp.Error.Code != api.CodeRateLimited {
		t.Fatalf("换席或历史覆盖重置了额度：%+v", resp)
	}
	f.clock.Advance(time.Nanosecond)
	send(player, 1)
	if resp := f.chat(t, player, "仅第一条到期"); *resp.OK || resp.Error == nil || resp.Error.Code != api.CodeRateLimited {
		t.Fatalf("窗口边界应仅归还一条额度：%+v", resp)
	}
}

func TestChatRateWindowHistoryAndRetirement(t *testing.T) {
	f := newFixture(t, 3, `{}`)
	alice, bob := f.players[0].PlayerID, f.players[1].PlayerID
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	msg := api.ClientMessage{Type: api.MsgChat, RoomID: f.roomID, RequestID: "old", Text: "过期连接"}
	if err := f.manager.Chat(ctx, alice, msg, f.sink.reply(alice)); err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 5; i++ {
		if resp := f.chat(t, alice, strconv.Itoa(i)); !*resp.OK {
			t.Fatal(resp.Error)
		}
	}
	f.clock.Advance(5*time.Second - time.Nanosecond)
	if resp := f.chat(t, alice, "过快"); *resp.OK || resp.Error == nil || resp.Error.Code != api.CodeRateLimited {
		t.Fatalf("未正确限流：%+v", resp)
	}
	if resp := f.chat(t, bob, "6"); !*resp.OK {
		t.Fatalf("他人发言不应占额度：%v", resp.Error)
	}
	first := f.chatHistory(t, bob)
	f.clock.Advance(time.Nanosecond)
	for i := 7; i <= 163; i++ {
		if resp := f.chat(t, alice, strconv.Itoa(i)); !*resp.OK {
			t.Fatal(resp.Error)
		}
		f.clock.Advance(time.Second)
	}
	last := f.chatHistory(t, bob)
	if len(first) != 6 || first[0].ID != 1 || first[0].Text != "1" || len(last) != 80 {
		t.Fatalf("旧请求写入、历史被覆盖或窗口大小错误：%+v，最近 %d 条", first, len(last))
	}
	for i, entry := range last {
		if want := i + 84; entry.ID != int64(want) || entry.Text != strconv.Itoa(want) {
			t.Fatalf("第 %d 条补齐消息错误：%+v", i, entry)
		}
	}
	f.clock.Advance(24 * time.Hour)
	if err := f.manager.Chat(t.Context(), alice, msg, f.sink.reply(alice)); err == nil || err.Code != api.CodeNotInRoom {
		t.Fatalf("过期后仍然能够发言：%v", err)
	}
	f.manager.newID = func(string) string { return f.roomID }
	if _, err := f.manager.Create(alice, "新房", 3, true, nil, nil); err != nil {
		t.Fatal(err)
	}
	if history := f.chatHistory(t, alice); len(history) != 0 {
		t.Fatalf("新房读取到旧房公屏：%+v", history)
	}
}
