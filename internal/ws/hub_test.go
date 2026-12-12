package ws

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	"go.uber.org/zap"

	"touranki-server/internal/api"
	"touranki-server/internal/session"
)

// actionCall 记录一次被转交的对局操作。
type actionCall struct {
	roomID    string
	playerID  string
	requestID string
	action    string
}

// fakeRooms 是 Rooms 的假实现。
//
// response 和 sync 走绑定原连接的 reply，快照广播仍按玩家地址投递。
type fakeRooms struct {
	mu sync.Mutex

	hub       Sink
	roomOf    map[string]string
	members   map[string][]string
	snapshot  *api.Room
	state     *api.RoomState
	events    json.RawMessage
	stateErr  *api.Error
	actionErr *api.Error
	chatErr   *api.Error

	presence []string
	actions  []actionCall
}

func (f *fakeRooms) RoomOf(playerID string) (string, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	roomID, ok := f.roomOf[playerID]
	return roomID, ok
}

func (f *fakeRooms) Sync(ctx context.Context, roomID, playerID string, sinceSeq *int64, reply func(api.ServerMessage) bool) *api.Error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.stateErr != nil {
		return f.stateErr
	}
	if f.state == nil {
		return api.NewError(api.CodeRoomNotFound, "房间不存在")
	}
	state := f.state
	if !reply(api.ServerMessage{
		Type: api.MsgState, Seq: &state.Seq, State: state.State, Private: state.Private,
		Pending: state.Pending, LegalActions: state.LegalActions, WaitingFor: state.WaitingFor,
	}) {
		return nil
	}
	if sinceSeq != nil && len(f.events) > 0 && string(f.events) != "[]" {
		reply(api.ServerMessage{Type: api.MsgEvents, Seq: &state.Seq, Events: f.events})
	}
	return nil
}

func (f *fakeRooms) Action(ctx context.Context, roomID, playerID, requestID string, action json.RawMessage, reply func(api.ServerMessage) bool) *api.Error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.actions = append(f.actions, actionCall{roomID: roomID, playerID: playerID, requestID: requestID, action: string(action)})
	if f.actionErr != nil {
		return f.actionErr
	}
	ok := true
	reply(api.ServerMessage{Type: api.MsgResponse, RequestID: requestID, OK: &ok})
	f.hub.Deliver(playerID, api.ServerMessage{Type: api.MsgState, Seq: &f.state.Seq, State: f.state.State})
	return nil
}

func (f *fakeRooms) Chat(context.Context, string, api.ClientMessage, func(api.ServerMessage) bool) *api.Error {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.chatErr
}

func (f *fakeRooms) PresenceChanged(playerID string) {
	f.mu.Lock()
	f.presence = append(f.presence, playerID)
	hub, snapshot := f.hub, f.snapshot
	members := append([]string(nil), f.members[f.roomOf[playerID]]...)
	f.mu.Unlock()

	if hub == nil || snapshot == nil {
		return
	}
	// 在线状态变化后，房间快照广播给房间内所有成员（docs/server.md 的 online 字段）。
	for _, member := range members {
		hub.Deliver(member, api.ServerMessage{Type: api.MsgRoom, Room: snapshot})
	}
}

// joinRoom 把玩家放进房间。
func (f *fakeRooms) joinRoom(playerID, roomID string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.roomOf[playerID] = roomID
	f.members[roomID] = append(f.members[roomID], playerID)
}

// setRoomState 设置房间快照与状态。
func (f *fakeRooms) setRoomState(snapshot *api.Room, state *api.RoomState, events json.RawMessage) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.snapshot, f.state, f.events = snapshot, state, events
}

// useRoom 让玩家成为某房间的成员，并准备好房间快照与状态。
func (f *fakeRooms) useRoom(playerID, roomID string, state *api.RoomState, events json.RawMessage) {
	f.joinRoom(playerID, roomID)
	f.setRoomState(&api.Room{
		RoomID:       roomID,
		Name:         "周末局",
		Phase:        api.PhaseWaiting,
		HostPlayerID: playerID,
		MaxPlayers:   8,
		IsPublic:     true,
	}, state, events)
}

func (f *fakeRooms) presenceCalls(playerID string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	count := 0
	for _, got := range f.presence {
		if got == playerID {
			count++
		}
	}
	return count
}

func (f *fakeRooms) actionCalls() []actionCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]actionCall(nil), f.actions...)
}

// harness 是一台围绕 Hub 的测试服务器。
type harness struct {
	hub      *Hub
	rooms    *fakeRooms
	sessions *session.Store
	wsURL    string
	httpURL  string
}

// newHarness 启动测试服务器；tune 可在构造前调整依赖（例如缩短超时）。
func newHarness(t *testing.T, tune func(*Deps)) *harness {
	t.Helper()
	rooms := &fakeRooms{roomOf: map[string]string{}, members: map[string][]string{}}
	deps := Deps{
		Sessions: session.NewStore(),
		Rooms:    rooms,
		Logger:   zap.NewNop(),
		Now:      time.Now,
	}
	if tune != nil {
		tune(&deps)
	}
	hub := NewHub(deps)
	rooms.hub = hub

	server := httptest.NewServer(hub)
	t.Cleanup(server.Close)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := hub.Shutdown(ctx); err != nil {
			t.Errorf("测试结束时连接未排空: %v", err)
		}
	})

	return &harness{
		hub:      hub,
		rooms:    rooms,
		sessions: deps.Sessions,
		wsURL:    "ws" + strings.TrimPrefix(server.URL, "http") + "/api/v1/ws",
		httpURL:  server.URL + "/api/v1/ws",
	}
}

func (h *Hub) snapshotConns() []*conn {
	h.mu.Lock()
	defer h.mu.Unlock()
	conns := make([]*conn, 0, len(h.conns))
	for _, c := range h.conns {
		conns = append(conns, c)
	}
	return conns
}

func (h *harness) newSession(t *testing.T, name string) session.Session {
	t.Helper()
	sess, err := h.sessions.Create(name)
	if err != nil {
		t.Fatalf("创建会话失败: %v", err)
	}
	return sess
}

// received 是一条收到的服务端消息：原文用于断言原样回显，解析结果用于断言字段。
type received struct {
	raw []byte
	msg api.ServerMessage
}

// testClient 是真实的 WebSocket 客户端（auth 走首条消息，不用 Authorization）。
type testClient struct {
	conn *websocket.Conn
	msgs chan received
	errs chan error
}

// connect 拨号并在后台持续读取。
func (h *harness) connect(t *testing.T) *testClient {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, _, err := websocket.Dial(ctx, h.wsURL, nil)
	if err != nil {
		t.Fatalf("拨号失败: %v", err)
	}
	client := &testClient{
		conn: conn,
		msgs: make(chan received, 32),
		errs: make(chan error, 1),
	}
	t.Cleanup(func() { _ = conn.CloseNow() })
	go client.readLoop()
	return client
}

// authenticate 拨号并发送首条 auth 消息。
func (h *harness) authenticate(t *testing.T, token string) *testClient {
	t.Helper()
	client := h.connect(t)
	client.send(t, api.ClientMessage{Type: api.MsgAuth, Token: token})
	return client
}

// readLoop 只通过 channel 汇报结果（不在测试协程里，不能调用 t.Fatal）。
func (c *testClient) readLoop() {
	for {
		_, data, err := c.conn.Read(context.Background())
		if err != nil {
			c.errs <- err
			return
		}
		var msg api.ServerMessage
		if err := json.Unmarshal(data, &msg); err != nil {
			c.errs <- err
			return
		}
		c.msgs <- received{raw: data, msg: msg}
	}
}

func (c *testClient) send(t *testing.T, msg any) {
	t.Helper()
	payload, err := json.Marshal(msg)
	if err != nil {
		t.Fatalf("序列化消息失败: %v", err)
	}
	c.sendRaw(t, string(payload))
}

func (c *testClient) sendRaw(t *testing.T, payload string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := c.conn.Write(ctx, websocket.MessageText, []byte(payload)); err != nil {
		t.Fatalf("发送消息失败: %v", err)
	}
}

// expect 等待一条指定类型的消息。
func (c *testClient) expect(t *testing.T, msgType string) received {
	t.Helper()
	select {
	case got := <-c.msgs:
		if got.msg.Type != msgType {
			t.Fatalf("期望 %q 消息，收到 %q：%s", msgType, got.msg.Type, got.raw)
		}
		return got
	case err := <-c.errs:
		t.Fatalf("等待 %q 消息时连接结束: %v", msgType, err)
	case <-time.After(3 * time.Second):
		t.Fatalf("等待 %q 消息超时", msgType)
	}
	return received{}
}

// expectClosed 等待连接以指定关闭码结束并返回关闭原因。
func (c *testClient) expectClosed(t *testing.T, code int) string {
	t.Helper()
	select {
	case err := <-c.errs:
		var closed websocket.CloseError
		if !errors.As(err, &closed) || int(closed.Code) != code {
			t.Fatalf("期望关闭码 %d，实际: %v", code, err)
		}
		return closed.Reason
	case got := <-c.msgs:
		t.Fatalf("期望连接关闭，却收到 %q 消息: %s", got.msg.Type, got.raw)
	case <-time.After(3 * time.Second):
		t.Fatalf("等待关闭码 %d 超时", code)
	}
	return ""
}

// expectSilence 断言在给定时长内既没有消息、连接也没有结束。
func (c *testClient) expectSilence(t *testing.T, d time.Duration) {
	t.Helper()
	select {
	case got := <-c.msgs:
		t.Fatalf("期望没有消息，却收到 %q: %s", got.msg.Type, got.raw)
	case err := <-c.errs:
		t.Fatalf("期望连接保持，却已结束: %v", err)
	case <-time.After(d):
	}
}

// waitFor 轮询等待条件成立（在线状态等由服务端异步收尾）。
func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("条件在超时前未满足")
}

func TestUnauthenticatedConnectionIsRejected(t *testing.T) {
	h := newHarness(t, nil)
	sess := h.newSession(t, "灵梦")

	t.Run("首条消息不是 auth", func(t *testing.T) {
		client := h.connect(t)
		client.send(t, api.ClientMessage{Type: api.MsgSync, Token: sess.Token})
		client.expectClosed(t, api.CloseUnauthorized)
	})

	t.Run("首条消息不是合法 JSON", func(t *testing.T) {
		client := h.connect(t)
		client.sendRaw(t, "not json at all")
		client.expectClosed(t, api.CloseUnauthorized)
	})

	t.Run("令牌无效", func(t *testing.T) {
		client := h.connect(t)
		client.send(t, api.ClientMessage{Type: api.MsgAuth, Token: "tk_not_a_real_token"})
		client.expectClosed(t, api.CloseUnauthorized)
	})

	// 未完成鉴权的连接不得改动在线状态（docs/server.md：token 即身份）。
	if h.sessions.IsOnline(sess.PlayerID) {
		t.Fatal("未完成鉴权的连接不得把玩家置为在线")
	}
}

func TestAuthTimeoutClosesConnection(t *testing.T) {
	h := newHarness(t, func(deps *Deps) { deps.AuthTimeout = 50 * time.Millisecond })

	client := h.connect(t) // 什么都不发
	client.expectClosed(t, api.CloseUnauthorized)
}

func TestAuthSendsWelcome(t *testing.T) {
	h := newHarness(t, nil)
	sess := h.newSession(t, "灵梦控")

	client := h.authenticate(t, sess.Token)
	got := client.expect(t, api.MsgWelcome)
	if got.msg.PlayerID != sess.PlayerID {
		t.Fatalf("welcome.player_id = %q，期望 %q", got.msg.PlayerID, sess.PlayerID)
	}
	if got.msg.Name != sess.Name {
		t.Fatalf("welcome.name = %q，期望 %q", got.msg.Name, sess.Name)
	}
	if got.msg.FrontendProtocol != api.FrontendProtocol {
		t.Fatalf("welcome.frontend_protocol = %d，期望 %d", got.msg.FrontendProtocol, api.FrontendProtocol)
	}
	if got.msg.ServerTime == nil {
		t.Fatal("welcome 必须带 server_time")
	}
	if !h.sessions.IsOnline(sess.PlayerID) {
		t.Fatal("鉴权成功后玩家应在线")
	}
	// 不在房间内：除 welcome 外不再推送任何东西。
	client.expectSilence(t, 150*time.Millisecond)
}

func TestPingPongEchoesTS(t *testing.T) {
	h := newHarness(t, nil)
	sess := h.newSession(t, "魔理沙")

	client := h.authenticate(t, sess.Token)
	client.expect(t, api.MsgWelcome)

	client.sendRaw(t, `{"type":"ping","ts":1737000000123}`)
	got := client.expect(t, api.MsgPong)
	if !strings.Contains(string(got.raw), `"ts":1737000000123`) {
		t.Fatalf("pong 必须原样回显 ts，实际: %s", got.raw)
	}

	client.sendRaw(t, `{"type":"ping"}`)
	got = client.expect(t, api.MsgPong)
	if strings.Contains(string(got.raw), `"ts"`) {
		t.Fatalf("客户端没给 ts 时服务端不应虚构，实际: %s", got.raw)
	}
}

func TestNewConnectionSupersedesOldOne(t *testing.T) {
	h := newHarness(t, nil)
	sess := h.newSession(t, "灵梦控")

	first := h.authenticate(t, sess.Token)
	first.expect(t, api.MsgWelcome)

	second := h.authenticate(t, sess.Token)
	second.expect(t, api.MsgWelcome)

	// 旧连接被 4002 关闭（docs/server.md：一位玩家同时只保留一条实时连接）。
	first.expectClosed(t, api.CloseBadMessage)

	if !h.sessions.IsOnline(sess.PlayerID) {
		t.Fatal("顶掉旧连接后玩家仍应在线，旧连接的收尾不得把他标成离线")
	}
	second.sendRaw(t, `{"type":"ping","ts":1}`)
	second.expect(t, api.MsgPong)
}

func TestExpireClosesOnlyCurrentConnectionAndKeepsSession(t *testing.T) {
	h := newHarness(t, nil)
	sess := h.newSession(t, "灵梦")
	first := h.authenticate(t, sess.Token)
	first.expect(t, api.MsgWelcome)
	finished := h.hub.snapshotConns()[0].finished

	other := h.newSession(t, "魔理沙")
	peer := h.authenticate(t, other.Token)
	peer.expect(t, api.MsgWelcome)

	h.hub.Expire(sess.PlayerID)
	// 不等旧连接收到关闭帧就用同一个 token 重连。
	next := h.authenticate(t, sess.Token)
	if got := next.expect(t, api.MsgWelcome); got.msg.PlayerID != sess.PlayerID {
		t.Fatalf("重连后的玩家身份变化: %s", got.raw)
	}
	if reason := first.expectClosed(t, api.CloseRoomExpired); reason != "ROOM_EXPIRED" {
		t.Fatalf("错误的房间过期关闭原因: %q", reason)
	}
	select {
	case <-finished:
	case <-time.After(3 * time.Second):
		t.Fatal("房间过期后旧连接未退出")
	}
	if !h.sessions.IsOnline(sess.PlayerID) {
		t.Fatal("旧连接退出后重连玩家应保持在线")
	}
	h.hub.Deliver(sess.PlayerID, api.ServerMessage{Type: api.MsgPong})
	next.expect(t, api.MsgPong)
	peer.send(t, api.ClientMessage{Type: api.MsgPing})
	peer.expect(t, api.MsgPong)
}

func TestDeliverOnlyReachesAddressedPlayer(t *testing.T) {
	h := newHarness(t, nil)
	alice := h.newSession(t, "灵梦")
	marisa := h.newSession(t, "魔理沙")

	aliceClient := h.authenticate(t, alice.Token)
	aliceClient.expect(t, api.MsgWelcome)
	marisaClient := h.authenticate(t, marisa.Token)
	marisaClient.expect(t, api.MsgWelcome)

	h.hub.Deliver(alice.PlayerID, api.ServerMessage{Type: api.MsgPong, TS: json.RawMessage("42")})
	got := aliceClient.expect(t, api.MsgPong)
	if !strings.Contains(string(got.raw), `"ts":42`) {
		t.Fatalf("收件人应收到投递的消息，实际: %s", got.raw)
	}
	marisaClient.expectSilence(t, 150*time.Millisecond)

	// 未知玩家是静默 no-op：不 panic、不阻塞。
	h.hub.Deliver("p-unknown", api.ServerMessage{Type: api.MsgPong})
}

func TestBadMessageClosesConnection(t *testing.T) {
	h := newHarness(t, nil)
	sess := h.newSession(t, "灵梦")

	t.Run("未知消息类型", func(t *testing.T) {
		client := h.authenticate(t, sess.Token)
		client.expect(t, api.MsgWelcome)
		client.sendRaw(t, `{"type":"teleport","action":{}}`)
		client.expectClosed(t, api.CloseBadMessage)
	})

	// 断开后在线状态必须清掉，房间里的其他人才能看到 online:false。
	waitFor(t, func() bool { return !h.sessions.IsOnline(sess.PlayerID) })
}

func TestMalformedJSONClosesConnection(t *testing.T) {
	h := newHarness(t, nil)
	sess := h.newSession(t, "灵梦")

	client := h.authenticate(t, sess.Token)
	client.expect(t, api.MsgWelcome)

	client.sendRaw(t, `{"type":"ping",}`)
	client.expectClosed(t, api.CloseBadMessage)
}

func TestHeartbeatTimeoutClosesConnection(t *testing.T) {
	h := newHarness(t, func(deps *Deps) { deps.HeartbeatTimeout = 50 * time.Millisecond })
	sess := h.newSession(t, "灵梦")

	client := h.authenticate(t, sess.Token)
	client.expect(t, api.MsgWelcome)

	// 之后不再发任何消息：库自动回的 pong 不算客户端消息，不刷新心跳（docs/server.md）。
	client.expectClosed(t, api.CloseHeartbeatMiss)
}

func TestAuthSubscribesToCurrentRoom(t *testing.T) {
	h := newHarness(t, nil)
	sess := h.newSession(t, "灵梦控")
	h.rooms.useRoom(sess.PlayerID, "r-1a2b", &api.RoomState{
		Seq:          7,
		State:        json.RawMessage(`{"phase":"running"}`),
		Private:      json.RawMessage(`{"role_card":"reimu"}`),
		LegalActions: json.RawMessage(`[{"type":"move","mode":"dice"}]`),
		WaitingFor:   "p-2",
	}, nil)

	client := h.authenticate(t, sess.Token)
	client.expect(t, api.MsgWelcome)

	// 已在本房间内：自动订阅，先收到房间快照，再收到补发的 state。
	room := client.expect(t, api.MsgRoom)
	if room.msg.Room == nil || room.msg.Room.RoomID != "r-1a2b" {
		t.Fatalf("room 消息应携带房间快照，实际: %s", room.raw)
	}
	if room.msg.Room.Name != "周末局" {
		t.Fatalf("房间快照应原样投递，实际: %s", room.raw)
	}

	state := client.expect(t, api.MsgState)
	if state.msg.Seq == nil || *state.msg.Seq != 7 {
		t.Fatalf("state.seq 应为 7，实际: %s", state.raw)
	}
	if string(state.msg.State) != `{"phase":"running"}` {
		t.Fatalf("state.state = %s", state.msg.State)
	}
	if string(state.msg.Private) != `{"role_card":"reimu"}` {
		t.Fatalf("state.private = %s", state.msg.Private)
	}
	// docs/server.md：补发的 state 消息必须原样带上按收件人算的合法动作与询问归属。
	if string(state.msg.LegalActions) != `[{"type":"move","mode":"dice"}]` {
		t.Fatalf("state.legal_actions = %s", state.msg.LegalActions)
	}
	if state.msg.WaitingFor != "p-2" {
		t.Fatalf("state.waiting_for = %q, want p-2", state.msg.WaitingFor)
	}
	// docs/server.md：state 消息只带 seq/state/private/pending，房间快照由 room 消息负责。
	if state.msg.Room != nil {
		t.Fatal("state 消息不应携带 room 快照")
	}

	if got := h.rooms.presenceCalls(sess.PlayerID); got != 1 {
		t.Fatalf("鉴权后应通知一次在线状态变化，实际 %d 次", got)
	}
}

func TestActionIsForwardedToRooms(t *testing.T) {
	h := newHarness(t, nil)
	sess := h.newSession(t, "灵梦控")
	h.rooms.useRoom(sess.PlayerID, "r-1a2b", &api.RoomState{Seq: 3}, nil)

	client := h.authenticate(t, sess.Token)
	client.expect(t, api.MsgWelcome)
	client.expect(t, api.MsgRoom)
	client.expect(t, api.MsgState)

	client.send(t, api.ClientMessage{
		Type:      api.MsgAction,
		RequestID: "c-0001",
		Action:    json.RawMessage(`{"type":"move","mode":"dice"}`),
	})

	// response 由房间管理器自己推送；Hub 不得补发第二条（否则客户端会收到两条应答）。
	resp := client.expect(t, api.MsgResponse)
	if resp.msg.RequestID != "c-0001" || resp.msg.OK == nil || !*resp.msg.OK {
		t.Fatalf("response 消息不正确: %s", resp.raw)
	}
	client.expect(t, api.MsgState)
	client.send(t, api.ClientMessage{Type: api.MsgPing})
	client.expect(t, api.MsgPong)

	calls := h.rooms.actionCalls()
	if len(calls) != 1 {
		t.Fatalf("应转交一次操作，实际 %d 次", len(calls))
	}
	got := calls[0]
	if got.roomID != "r-1a2b" || got.playerID != sess.PlayerID || got.requestID != "c-0001" {
		t.Fatalf("转交的操作不正确: %+v", got)
	}
	if got.action != `{"type":"move","mode":"dice"}` {
		t.Fatalf("action 应原样透传，实际 %s", got.action)
	}
}

func TestActionOutsideRoomRepliesError(t *testing.T) {
	h := newHarness(t, nil)
	sess := h.newSession(t, "灵梦")

	client := h.authenticate(t, sess.Token)
	client.expect(t, api.MsgWelcome)

	client.send(t, api.ClientMessage{
		Type:      api.MsgAction,
		RequestID: "c-0002",
		Action:    json.RawMessage(`{"type":"pass"}`),
	})

	got := client.expect(t, api.MsgError)
	if got.msg.Error == nil || got.msg.Error.Code != api.CodeNotInRoom {
		t.Fatalf("不在房间内应回 NOT_IN_ROOM，实际: %s", got.raw)
	}
	if got.msg.RequestID != "c-0002" {
		t.Fatalf("error 应回带 request_id，实际: %s", got.raw)
	}
}

func TestRoomRoutingErrorsReachRequesterOnce(t *testing.T) {
	h := newHarness(t, nil)
	sess := h.newSession(t, "灵梦")
	h.rooms.useRoom(sess.PlayerID, "r-1", &api.RoomState{}, nil)
	client := h.authenticate(t, sess.Token)
	client.expect(t, api.MsgWelcome)
	client.expect(t, api.MsgRoom)
	client.expect(t, api.MsgState)

	h.rooms.mu.Lock()
	h.rooms.actionErr = api.NewError(api.CodeNotInRoom, "已离开")
	h.rooms.stateErr = api.NewError(api.CodeRoomNotFound, "房间不存在")
	h.rooms.chatErr = api.NewError(api.CodeNotInRoom, "已离开")
	h.rooms.mu.Unlock()
	client.sendRaw(t, `{"type":"action","request_id":"a1","action":{"type":"pass"}}`)
	client.sendRaw(t, `{"type":"sync","request_id":"s1"}`)
	client.sendRaw(t, `{"type":"chat","room_id":"r-1","request_id":"c1","text":"你好"}`)
	client.send(t, api.ClientMessage{Type: api.MsgPing})
	for _, want := range []struct{ id, code string }{{"a1", api.CodeNotInRoom}, {"s1", api.CodeRoomNotFound}, {"c1", api.CodeNotInRoom}} {
		got := client.expect(t, api.MsgError)
		if got.msg.RequestID != want.id || got.msg.Error == nil || got.msg.Error.Code != want.code {
			t.Fatalf("应按原 request_id 返回路由错误，实际: %s", got.raw)
		}
	}
	client.expect(t, api.MsgPong)
}

// blockedRooms 模拟已进入管理器但尚未返回的操作。替换连接不能等待它释放。
type blockedRooms struct {
	Rooms
	started chan pendingAction
	resume  chan struct{}
}

type pendingAction struct {
	ctx   context.Context
	reply func(api.ServerMessage) bool
}

func (r *blockedRooms) Action(ctx context.Context, roomID, playerID, requestID string, action json.RawMessage, reply func(api.ServerMessage) bool) *api.Error {
	r.started <- pendingAction{ctx, reply}
	<-r.resume
	return nil
}

func TestReplacementCancelsInFlightActionAndShutdownWaitsForIt(t *testing.T) {
	blocked := &blockedRooms{started: make(chan pendingAction, 1), resume: make(chan struct{})}
	h := newHarness(t, func(deps *Deps) {
		blocked.Rooms = deps.Rooms
		deps.Rooms = blocked
	})
	resume := sync.OnceFunc(func() { close(blocked.resume) })
	defer resume()
	sess := h.newSession(t, "灵梦")
	h.rooms.useRoom(sess.PlayerID, "r-1", &api.RoomState{Seq: 7}, nil)
	old := h.authenticate(t, sess.Token)
	old.expect(t, api.MsgWelcome)
	old.expect(t, api.MsgRoom)
	old.expect(t, api.MsgState)
	old.sendRaw(t, `{"type":"action","request_id":"old","action":{"type":"pass"}}`)
	var call pendingAction
	select {
	case call = <-blocked.started:
	case <-time.After(3 * time.Second):
		t.Fatal("旧连接请求未到达房间")
	}

	next := h.authenticate(t, sess.Token)
	next.expect(t, api.MsgWelcome)
	if call.ctx.Err() == nil {
		t.Fatal("新连接收到 welcome 时，旧连接的请求仍可提交")
	}
	if call.reply(api.ServerMessage{Type: api.MsgResponse, RequestID: "old"}) {
		t.Fatal("已失效的回执仍然入队")
	}
	old.expectClosed(t, api.CloseBadMessage)
	next.expect(t, api.MsgRoom)
	next.expect(t, api.MsgState)
	next.send(t, api.ClientMessage{Type: api.MsgPing})
	next.expect(t, api.MsgPong)
	if !h.sessions.IsOnline(sess.PlayerID) {
		t.Fatal("旧连接被替换后不应把新连接标记为离线")
	}

	// 排除新连接，只剩已经不在投递表内、仍在等待房间的旧请求。
	finished := h.hub.snapshotConns()[0].finished
	_ = next.conn.CloseNow()
	select {
	case <-finished:
	case <-time.After(3 * time.Second):
		t.Fatal("新连接未收尾")
	}
	expired, cancel := context.WithCancel(context.Background())
	cancel()
	if err := h.hub.Shutdown(expired); !errors.Is(err, context.Canceled) {
		t.Fatalf("停机漏等被替换的在途请求: %v", err)
	}
	resume()
	ctx, stop := context.WithTimeout(context.Background(), 3*time.Second)
	defer stop()
	if err := h.hub.Shutdown(ctx); err != nil {
		t.Fatalf("在途请求退出后应能继续排空: %v", err)
	}
}

// 在 HTTP 已完成升级后挡住第一条数据帧，不靠填满内核缓冲区模拟慢读者。
type pausedTransport struct {
	http.ResponseWriter
	paused chan struct{}
	resume chan struct{}
}

func (p pausedTransport) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	conn, rw, err := p.ResponseWriter.(http.Hijacker).Hijack()
	if err == nil {
		rw.Writer.Reset(&pausedWriter{Writer: conn, paused: p.paused, resume: p.resume})
	}
	return conn, rw, err
}

type pausedWriter struct {
	io.Writer
	once   sync.Once
	paused chan struct{}
	resume chan struct{}
}

func (w *pausedWriter) Write(b []byte) (int, error) {
	w.once.Do(func() {
		close(w.paused)
		<-w.resume
	})
	return w.Writer.Write(b)
}

func TestSlowReaderDoesNotBlockRoomOrEscapeShutdown(t *testing.T) {
	h := newHarness(t, nil)
	other := h.newSession(t, "魔理沙")
	peer := h.authenticate(t, other.Token)
	peer.expect(t, api.MsgWelcome)
	peerFinished := h.hub.snapshotConns()[0].finished

	paused, resume := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(resume) })
	defer release()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h.hub.ServeHTTP(pausedTransport{w, paused, resume}, r)
	}))
	t.Cleanup(server.Close)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	slow := h.newSession(t, "灵梦")
	client, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(server.URL, "http")+"/api/v1/ws", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer client.CloseNow()
	if err := client.Write(ctx, websocket.MessageText, []byte(`{"type":"auth","token":"`+slow.Token+`"}`)); err != nil {
		t.Fatal(err)
	}
	select {
	case <-paused:
	case <-ctx.Done():
		t.Fatal("写协程没有开始写 welcome")
	}

	go func() {
		for range outboundQueueSize + 1 {
			h.hub.Deliver(slow.PlayerID, api.ServerMessage{Type: api.MsgRoom})
		}
		h.hub.Deliver(other.PlayerID, api.ServerMessage{Type: api.MsgRoom})
	}()
	peer.expect(t, api.MsgRoom)
	_ = peer.conn.CloseNow()
	select {
	case <-peerFinished:
	case <-ctx.Done():
		t.Fatal("健康连接未收尾")
	}

	expired, stop := context.WithCancel(context.Background())
	stop()
	if err := h.hub.Shutdown(expired); !errors.Is(err, context.Canceled) {
		t.Fatalf("写协程阻塞时停机未等待: %v", err)
	}
	release()
	_, data, err := client.Read(ctx)
	var welcome api.ServerMessage
	if err != nil || json.Unmarshal(data, &welcome) != nil || welcome.Type != api.MsgWelcome {
		t.Fatalf("首帧不是 welcome: %s, %v", data, err)
	}
	if _, _, err := client.Read(ctx); websocket.CloseStatus(err) != api.CloseBadMessage {
		t.Fatalf("队列溢出应以 4002 关闭，不能继续发送积压帧或被停机码覆盖: %v", err)
	}
	if err := h.hub.Shutdown(ctx); err != nil {
		t.Fatalf("写协程恢复后未排空: %v", err)
	}
}

func TestShutdownIncludesUnauthenticatedConnections(t *testing.T) {
	h := newHarness(t, nil)
	client := h.connect(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := h.hub.Shutdown(ctx); err != nil {
		t.Fatalf("停机未排空等待 auth 的连接: %v", err)
	}
	client.expectClosed(t, int(websocket.StatusGoingAway))
}

// waitForWithin 轮询等待条件成立，超时即失败。
func waitForWithin(t *testing.T, d time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("条件在超时前未满足")
}

func TestShutdownDrainsConnections(t *testing.T) {
	h := newHarness(t, nil)
	baseline := runtime.NumGoroutine()

	alice := h.newSession(t, "灵梦")
	marisa := h.newSession(t, "魔理沙")
	aliceClient := h.authenticate(t, alice.Token)
	aliceClient.expect(t, api.MsgWelcome)
	marisaClient := h.authenticate(t, marisa.Token)
	marisaClient.expect(t, api.MsgWelcome)

	live := h.hub.snapshotConns()
	if len(live) != 2 {
		t.Fatalf("应登记 2 条连接，实际 %d", len(live))
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := h.hub.Shutdown(ctx); err != nil {
		t.Fatalf("停机应当顺利排空，实际: %v", err)
	}

	// 两个客户端都必须收到 1001（going away）。
	aliceClient.expectClosed(t, int(websocket.StatusGoingAway))
	marisaClient.expectClosed(t, int(websocket.StatusGoingAway))
	if h.sessions.IsOnline(alice.PlayerID) || h.sessions.IsOnline(marisa.PlayerID) {
		t.Fatal("停机后不应有玩家仍被标记在线")
	}

	// 幂等：再次调用不再有连接可等，直接返回 nil。
	if err := h.hub.Shutdown(ctx); err != nil {
		t.Fatalf("重复停机应为 nil，实际: %v", err)
	}

	if got := h.hub.snapshotConns(); len(got) != 0 {
		t.Fatalf("停机后 Hub 不应再登记连接，实际 %d 条", len(got))
	}
	for _, c := range live {
		select {
		case <-c.finished:
		default:
			t.Fatal("Shutdown 返回时连接尚未收尾")
		}
	}
	// 正常关闭握手已经由写协程完成，不能留下后台处理连接的协程。
	waitForWithin(t, 5*time.Second, func() bool { return runtime.NumGoroutine() <= baseline+2 })
}

func TestShutdownRejectsNewConnections(t *testing.T) {
	h := newHarness(t, nil)

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := h.hub.Shutdown(ctx); err != nil {
		t.Fatalf("空 Hub 停机应为 nil，实际: %v", err)
	}

	resp, err := http.Get(h.httpURL)
	if err != nil {
		t.Fatalf("请求失败: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("停机期间应返回 503，实际 %d", resp.StatusCode)
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("读取响应失败: %v", err)
	}
	var env api.Envelope
	if err := json.Unmarshal(body, &env); err != nil || env.Error == nil {
		t.Fatalf("503 应带错误信封，实际: %s", body)
	}

	// WebSocket 握手同样被拒。
	dialCtx, dialCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer dialCancel()
	if conn, _, err := websocket.Dial(dialCtx, h.wsURL, nil); err == nil {
		_ = conn.CloseNow()
		t.Fatal("停机期间不应接受新的实时连接")
	}
}

func TestNonGetMethodIsRejected(t *testing.T) {
	h := newHarness(t, nil)

	resp, err := http.Post(h.httpURL, "application/json", nil)
	if err != nil {
		t.Fatalf("请求失败: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("非 GET 请求应返回 405，实际 %d", resp.StatusCode)
	}
	if got := resp.Header.Get("Allow"); got != http.MethodGet {
		t.Fatalf("405 应带 Allow: GET，实际 %q", got)
	}
	var env api.Envelope
	if err := json.NewDecoder(resp.Body).Decode(&env); err != nil || env.Error == nil || env.Error.Code != api.CodeBadMessage {
		t.Fatalf("405 应带错误信封: %+v, %v", env, err)
	}
}

func TestDisallowedOriginIsRejected(t *testing.T) {
	h := newHarness(t, func(deps *Deps) {
		deps.Config.AllowedOrigins = []string{"http://localhost:5173"}
	})

	req, err := http.NewRequest(http.MethodGet, h.httpURL, nil)
	if err != nil {
		t.Fatalf("构造请求失败: %v", err)
	}
	req.Header.Set("Origin", "http://evil.example")
	req.Header.Set("Connection", "Upgrade")
	req.Header.Set("Upgrade", "websocket")
	req.Header.Set("Sec-WebSocket-Version", "13")
	req.Header.Set("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("请求失败: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("白名单外的来源应在升级前被拒 403，实际 %d", resp.StatusCode)
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("读取响应失败: %v", err)
	}
	var env api.Envelope
	if err := json.Unmarshal(body, &env); err != nil || env.Error == nil || env.Error.Code != api.CodeForbidden {
		t.Fatalf("403 应带 FORBIDDEN 信封，实际: %s", body)
	}
}

func TestWebSocketUsesActualSchemeAndExactOrigin(t *testing.T) {
	h := newHarness(t, func(deps *Deps) {
		deps.Config.AllowedOrigins = []string{"https://[::1]"}
	})
	origin := strings.TrimSuffix(h.httpURL, "/api/v1/ws")
	for _, tc := range []struct {
		origin  string
		allowed bool
	}{
		{origin, true},
		{strings.Replace(origin, "http://", "https://", 1), false},
		{"https://[::1]", true},
		{"http://[::1]:443", false},
		{"https://[::1]:443/not-an-origin", false},
	} {
		t.Run(tc.origin, func(t *testing.T) {
			header := http.Header{"Origin": {tc.origin}, "X-Forwarded-Proto": {"https"}}
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			conn, resp, err := websocket.Dial(ctx, h.wsURL, &websocket.DialOptions{HTTPHeader: header})
			if conn != nil {
				defer conn.CloseNow()
			}
			if tc.allowed {
				if err != nil {
					t.Fatalf("合法来源握手失败: %v", err)
				}
			} else if err == nil || resp == nil || resp.StatusCode != http.StatusForbidden {
				t.Fatalf("非法来源握手应为 403: %v, %v", resp, err)
			}
		})
	}
}

func TestAllowlistedOriginCanConnect(t *testing.T) {
	h := newHarness(t, func(deps *Deps) {
		deps.Config.AllowedOrigins = []string{"http://localhost:5173"}
	})
	sess := h.newSession(t, "灵梦")

	header := http.Header{}
	header.Set("Origin", "http://localhost:5173")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, _, err := websocket.Dial(ctx, h.wsURL, &websocket.DialOptions{HTTPHeader: header})
	if err != nil {
		t.Fatalf("白名单内的来源应能握手: %v", err)
	}
	t.Cleanup(func() { _ = conn.CloseNow() })

	client := &testClient{conn: conn, msgs: make(chan received, 4), errs: make(chan error, 1)}
	go client.readLoop()
	client.send(t, api.ClientMessage{Type: api.MsgAuth, Token: sess.Token})
	client.expect(t, api.MsgWelcome)
}

func TestSyncSendsStateAndEventsToRequesterOnly(t *testing.T) {
	h := newHarness(t, nil)
	host := h.newSession(t, "灵梦控")
	guest := h.newSession(t, "魔理沙")
	h.rooms.useRoom(host.PlayerID, "r-1a2b", &api.RoomState{
		Seq:   12,
		State: json.RawMessage(`{"phase":"running"}`),
	}, json.RawMessage(`[{"seq":11,"type":"move"}]`))
	h.rooms.joinRoom(guest.PlayerID, "r-1a2b")

	hostClient := h.authenticate(t, host.Token)
	hostClient.expect(t, api.MsgWelcome)
	hostClient.expect(t, api.MsgRoom)
	hostClient.expect(t, api.MsgState)

	guestClient := h.authenticate(t, guest.Token)
	guestClient.expect(t, api.MsgWelcome)
	guestClient.expect(t, api.MsgRoom)
	guestClient.expect(t, api.MsgState)
	// 客人上线会让房间管理器把最新快照广播给所有成员，房主也会收到一条。
	hostClient.expect(t, api.MsgRoom)

	since := int64(10)
	hostClient.send(t, api.ClientMessage{Type: api.MsgSync, SinceSeq: &since})

	state := hostClient.expect(t, api.MsgState)
	if state.msg.Seq == nil || *state.msg.Seq != 12 {
		t.Fatalf("sync 的 state.seq 应为 12，实际: %s", state.raw)
	}
	events := hostClient.expect(t, api.MsgEvents)
	if !strings.Contains(string(events.raw), `"seq":11`) {
		t.Fatalf("sync 应补发增量事件，实际: %s", events.raw)
	}
	// docs/server.md：补齐只发给请求者。
	guestClient.expectSilence(t, 150*time.Millisecond)
}
