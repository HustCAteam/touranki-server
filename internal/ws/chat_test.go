package ws

import (
	"encoding/json"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	"go.uber.org/zap"
	tourankicore "touranki-core"

	"touranki-server/internal/api"
	"touranki-server/internal/room"
	"touranki-server/internal/session"
)

func chatHarness(t *testing.T) (*harness, *room.Manager) {
	t.Helper()
	var rooms *room.Manager
	now := time.Now()
	h := newHarness(t, func(d *Deps) {
		rooms = room.New(room.Options{
			Sessions: d.Sessions,
			Core:     tourankicore.New(tourankicore.Options{Logger: zap.NewNop()}),
			Now:      func() time.Time { return now },
		})
		d.Rooms = rooms
	})
	rooms.SetSink(h.hub)
	return h, rooms
}

func chatRoom(t *testing.T, rooms *room.Manager, host session.Session) string {
	t.Helper()
	r, err := rooms.Create(host.PlayerID, "公屏测试", 3, true, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	return r.RoomID
}

func (h *harness) connectMember(t *testing.T, token string) *testClient {
	t.Helper()
	c := h.authenticate(t, token)
	c.expect(t, api.MsgWelcome)
	c.expect(t, api.MsgRoom)
	c.expect(t, api.MsgState)
	return c
}

func (c *testClient) expectChat(t *testing.T, roomID string, count int) []api.ChatMessage {
	t.Helper()
	got := c.expect(t, api.MsgChat)
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(got.raw, &fields); err != nil || len(fields) != 3 || string(fields["messages"]) == "null" || got.msg.ChatBatch == nil || got.msg.RoomID != roomID || len(got.msg.Messages) != count {
		t.Fatalf("公屏消息字段或数量错误：%s", got.raw)
	}
	return got.msg.Messages
}

// 同步读到 pong 为止，检查此前入队的消息，不用等待固定时长来猜测是否广播。
func (c *testClient) checkNoChat(t *testing.T) {
	t.Helper()
	c.send(t, api.ClientMessage{Type: api.MsgPing})
	c.expect(t, api.MsgPong)
}

func TestChatAuthenticationRoomIsolationAndReconnect(t *testing.T) {
	h, rooms := chatHarness(t)
	alice, bob, carol := h.newSession(t, "甲"), h.newSession(t, "乙"), h.newSession(t, "丙")
	one, two := chatRoom(t, rooms, alice), chatRoom(t, rooms, carol)
	send := api.ClientMessage{Type: api.MsgChat, RoomID: one, RequestID: "r1", Text: "你好"}
	syncOne := api.ClientMessage{Type: api.MsgChatSync, RoomID: one}
	anon := h.connect(t)
	anon.send(t, send)
	anon.expectClosed(t, api.CloseUnauthorized)
	a := h.connectMember(t, alice.Token)
	b := h.authenticate(t, bob.Token)
	b.expect(t, api.MsgWelcome)
	c := h.connectMember(t, carol.Token)
	deny := func(client *testClient) {
		t.Helper()
		for _, req := range []api.ClientMessage{send, syncOne} {
			client.send(t, req)
			got := client.expect(t, api.MsgError).msg
			if got.RequestID != req.RequestID || got.Error == nil || got.Error.Code != api.CodeNotInRoom {
				t.Fatalf("越权请求未拒绝：%+v", got)
			}
		}
	}
	deny(b)
	deny(c)
	a.send(t, syncOne)
	a.expectChat(t, one, 0)
	a.send(t, map[string]any{"type": "chat", "room_id": one, "request_id": "r1", "text": "　<甲>&你好  ", "name": "伪造", "player_id": bob.PlayerID, "id": 123, "sent_at": "fake"})
	if ack := a.expect(t, api.MsgResponse).msg; ack.RequestID != "r1" || ack.OK == nil || !*ack.OK || ack.Error != nil {
		t.Fatalf("公屏回执错误：%+v", ack)
	}
	first := a.expectChat(t, one, 1)[0]
	if first.ID != 1 || first.PlayerID != alice.PlayerID || first.Name != alice.Name || first.Text != "<甲>&你好" || first.SentAt.IsZero() {
		t.Fatalf("身份、文本或服务端时间错误：%+v", first)
	}
	b.checkNoChat(t)
	c.checkNoChat(t)
	if _, err := rooms.Join(one, bob.PlayerID); err != nil {
		t.Fatal(err)
	}
	a.expect(t, api.MsgRoom)
	b.expect(t, api.MsgRoom)
	b.checkNoChat(t)
	b.send(t, send)
	b.expect(t, api.MsgResponse)
	second := b.expectChat(t, one, 1)[0]
	if second.ID != 2 || second.PlayerID != bob.PlayerID || a.expectChat(t, one, 1)[0] != second {
		t.Fatal("房间成员看到的实时消息不同")
	}
	reconnected := h.connectMember(t, bob.Token)
	b.expectClosed(t, api.CloseBadMessage)
	a.expect(t, api.MsgRoom)
	reconnected.send(t, api.ClientMessage{Type: api.MsgSync})
	reconnected.expect(t, api.MsgState)
	reconnected.checkNoChat(t)
	reconnected.send(t, syncOne)
	if history := reconnected.expectChat(t, one, 2); history[0] != first || history[1] != second {
		t.Fatalf("补齐顺序或内容错误：%+v", history)
	}
	a.checkNoChat(t)
	if _, err := rooms.Leave(one, bob.PlayerID); err != nil {
		t.Fatal(err)
	}
	a.expect(t, api.MsgRoom)
	if _, err := rooms.Join(two, bob.PlayerID); err != nil {
		t.Fatal(err)
	}
	c.expect(t, api.MsgRoom)
	reconnected.expect(t, api.MsgRoom)
	deny(reconnected)
	a.send(t, send)
	a.expect(t, api.MsgResponse)
	a.expectChat(t, one, 1)
	reconnected.send(t, api.ClientMessage{Type: api.MsgChatSync, RoomID: two})
	reconnected.expectChat(t, two, 0)
	c.checkNoChat(t)
}

func TestChatUnicodeRejectionAndReconnectRateLimit(t *testing.T) {
	h, rooms := chatHarness(t)
	alice := h.newSession(t, "甲")
	id := chatRoom(t, rooms, alice)
	a := h.connectMember(t, alice.Token)
	for _, text := range []string{"", "　 \t", "a\x00b", "a\nb", "a\u0080b", "\u202eabc", "\u200b", strings.Repeat("𠀀", 201)} {
		a.send(t, api.ClientMessage{Type: api.MsgChat, RoomID: id, RequestID: "invalid", Text: text})
		got := a.expect(t, api.MsgResponse).msg
		if got.RequestID != "invalid" || got.OK == nil || *got.OK || got.Error == nil || got.Error.Code != api.CodeBadMessage || got.Error.Message == "" {
			t.Fatalf("未拒绝非法文本 %q：%+v", text, got)
		}
	}
	a.send(t, map[string]any{"type": "chat", "room_id": id, "request_id": "wrong", "text": 12})
	if got := a.expect(t, api.MsgError).msg; got.RequestID != "wrong" || got.Error == nil || got.Error.Code != api.CodeBadMessage {
		t.Fatalf("非字符串正文应拒绝：%+v", got)
	}
	a.send(t, api.ClientMessage{Type: api.MsgChat, RoomID: id, Text: "缺少请求编号"})
	a.expect(t, api.MsgError)
	a.send(t, api.ClientMessage{Type: api.MsgChatSync})
	a.expect(t, api.MsgError)
	text := strings.Repeat("𠀀", 200)
	send := api.ClientMessage{Type: api.MsgChat, RoomID: id, RequestID: "ok", Text: " " + text + "　"}
	for i := int64(1); i <= 5; i++ {
		a.send(t, send)
		a.expect(t, api.MsgResponse)
		if got := a.expectChat(t, id, 1)[0]; got.Text != text || got.ID != i {
			t.Fatalf("200 码点或连续编号错误：%+v", got)
		}
	}
	next := h.connectMember(t, alice.Token)
	a.expectClosed(t, api.CloseBadMessage)
	next.send(t, send)
	if got := next.expect(t, api.MsgResponse).msg; got.OK == nil || *got.OK || got.Error == nil || got.Error.Code != api.CodeRateLimited || got.RequestID != send.RequestID {
		t.Fatalf("重连绕过限流：%+v", got)
	}
	next.send(t, api.ClientMessage{Type: api.MsgChatSync, RoomID: id})
	next.expectChat(t, id, 5)
}

func TestChatConcurrentWebSocketsObserveSameOrder(t *testing.T) {
	h, rooms := chatHarness(t)
	players := []session.Session{h.newSession(t, "甲"), h.newSession(t, "乙"), h.newSession(t, "丙")}
	id := chatRoom(t, rooms, players[0])
	for _, p := range players[1:] {
		if _, err := rooms.Join(id, p.PlayerID); err != nil {
			t.Fatal(err)
		}
	}
	var clients []*testClient
	for _, player := range players {
		c := h.connectMember(t, player.Token)
		for _, earlier := range clients {
			earlier.expect(t, api.MsgRoom)
		}
		clients = append(clients, c)
	}
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i, c := range clients {
		payload, err := json.Marshal(api.ClientMessage{Type: api.MsgChat, RoomID: id, RequestID: players[i].PlayerID, Text: players[i].Name})
		if err != nil {
			t.Fatal(err)
		}
		wg.Go(func() {
			<-start
			if err := c.conn.Write(t.Context(), websocket.MessageText, payload); err != nil {
				t.Error(err)
			}
		})
	}
	close(start)
	wg.Wait()
	var reference []api.ChatMessage
	for i, c := range clients {
		var received []api.ChatMessage
		var ack bool
		for range len(clients) + 1 {
			select {
			case got := <-c.msgs:
				m := got.msg
				switch m.Type {
				case api.MsgResponse:
					if ack || m.RequestID != players[i].PlayerID || m.OK == nil || !*m.OK {
						t.Fatalf("并发回执投递错误：%s", got.raw)
					}
					ack = true
				case api.MsgChat:
					if m.ChatBatch == nil || m.RoomID != id || len(m.Messages) != 1 || m.Messages[0].ID != int64(len(received)+1) {
						t.Fatalf("并发消息错序：%s", got.raw)
					}
					received = append(received, m.Messages[0])
				default:
					t.Fatalf("收到公屏之外的推送：%s", got.raw)
				}
			case err := <-c.errs:
				t.Fatal(err)
			case <-time.After(3 * time.Second):
				t.Fatal("并发公屏消息超时")
			}
		}
		if !ack || (i > 0 && !reflect.DeepEqual(received, reference)) {
			t.Fatalf("并发公屏缺失回执或成员收件不一致：%+v", received)
		}
		reference = received
	}
}
