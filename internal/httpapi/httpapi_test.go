package httpapi

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"

	"touranki-server/internal/api"
	"touranki-server/internal/config"
	"touranki-server/internal/session"
)

// fixedTime 是注入给 Deps.Now 的固定时钟。
var fixedTime = time.Date(2026, 9, 13, 12, 0, 0, 0, time.UTC)

// createCall 记录一次 Rooms.Create 的入参。
type createCall struct {
	hostPlayerID string
	name         string
	maxPlayers   int
	isPublic     bool
	ruleset      json.RawMessage
	seed         *int64
}

// roomCall 记录一次带房间号与玩家身份的调用。
type roomCall struct {
	roomID   string
	playerID string
}

// stateCall 记录一次 Rooms.State 的入参。
type stateCall struct {
	roomID   string
	playerID string
	sinceSeq *int64
}

// fakeRooms 是 Rooms 的内存替身：记录入参并按需返回预置结果。
// readyCall 记录一次准备标记的设置。
type readyCall struct {
	roomID   string
	playerID string
	ready    bool
}

type botCall struct {
	roomID   string
	playerID string
	count    int
}

type fakeRooms struct {
	mu sync.Mutex

	createCalls []createCall
	joinCalls   []roomCall
	leaveCalls  []roomCall
	startCalls  []roomCall
	readyCalls  []readyCall
	botCalls    []botCall
	detailCalls []string
	stateCalls  []stateCall

	room    *api.Room
	state   *api.RoomState
	list    []*api.Room
	failure *api.Error
}

func (f *fakeRooms) Create(hostPlayerID, name string, maxPlayers int, isPublic bool, ruleset json.RawMessage, seed *int64) (*api.Room, *api.Error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.createCalls = append(f.createCalls, createCall{
		hostPlayerID: hostPlayerID,
		name:         name,
		maxPlayers:   maxPlayers,
		isPublic:     isPublic,
		ruleset:      append(json.RawMessage(nil), ruleset...),
		seed:         copyInt64(seed),
	})
	if f.failure != nil {
		return nil, f.failure
	}
	return f.room, nil
}

// Ready 记录准备标记的设置（fake 只做转发，语义由真实房间管理器的测试覆盖）。
func (f *fakeRooms) Ready(roomID, playerID string, ready bool) (*api.Room, *api.Error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.readyCalls = append(f.readyCalls, readyCall{roomID: roomID, playerID: playerID, ready: ready})
	if f.failure != nil {
		return nil, f.failure
	}
	return f.room, nil
}

func (f *fakeRooms) SetBots(roomID, playerID string, count int) (*api.Room, *api.Error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.botCalls = append(f.botCalls, botCall{roomID: roomID, playerID: playerID, count: count})
	if f.failure != nil {
		return nil, f.failure
	}
	return f.room, nil
}

// lastReady 返回最近一次准备调用；没有调用过则失败。
func (f *fakeRooms) lastReady(t *testing.T) readyCall {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.readyCalls) == 0 {
		t.Fatal("Rooms.Ready 未被调用")
	}
	return f.readyCalls[len(f.readyCalls)-1]
}

func (f *fakeRooms) lastBot(t *testing.T) botCall {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.botCalls) == 0 {
		t.Fatal("Rooms.SetBots 未被调用")
	}
	return f.botCalls[len(f.botCalls)-1]
}

func (f *fakeRooms) Join(roomID, playerID string) (*api.Room, *api.Error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.joinCalls = append(f.joinCalls, roomCall{roomID: roomID, playerID: playerID})
	if f.failure != nil {
		return nil, f.failure
	}
	return f.room, nil
}

func (f *fakeRooms) Leave(roomID, playerID string) (*api.Room, *api.Error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.leaveCalls = append(f.leaveCalls, roomCall{roomID: roomID, playerID: playerID})
	if f.failure != nil {
		return nil, f.failure
	}
	return f.room, nil
}

func (f *fakeRooms) Start(roomID, playerID string) (*api.Room, *api.Error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.startCalls = append(f.startCalls, roomCall{roomID: roomID, playerID: playerID})
	if f.failure != nil {
		return nil, f.failure
	}
	return f.room, nil
}

func (f *fakeRooms) Snapshot(roomID string) (*api.Room, *api.Error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.detailCalls = append(f.detailCalls, roomID)
	if f.failure != nil {
		return nil, f.failure
	}
	return f.room, nil
}

func (f *fakeRooms) List() []*api.Room {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.list
}

func (f *fakeRooms) State(roomID, playerID string, sinceSeq *int64) (*api.RoomState, *api.Error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.stateCalls = append(f.stateCalls, stateCall{roomID: roomID, playerID: playerID, sinceSeq: copyInt64(sinceSeq)})
	if f.failure != nil {
		return nil, f.failure
	}
	return f.state, nil
}

// callCount 返回替身收到的调用总数。
func (f *fakeRooms) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.createCalls) + len(f.joinCalls) + len(f.leaveCalls) + len(f.botCalls) +
		len(f.startCalls) + len(f.detailCalls) + len(f.stateCalls)
}

func (f *fakeRooms) lastCreate(t *testing.T) createCall {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.createCalls) == 0 {
		t.Fatal("Rooms.Create 未被调用")
	}
	return f.createCalls[len(f.createCalls)-1]
}

func (f *fakeRooms) lastJoin(t *testing.T) roomCall {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.joinCalls) == 0 {
		t.Fatal("Rooms.Join 未被调用")
	}
	return f.joinCalls[len(f.joinCalls)-1]
}

func (f *fakeRooms) lastState(t *testing.T) stateCall {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.stateCalls) == 0 {
		t.Fatal("Rooms.State 未被调用")
	}
	return f.stateCalls[len(f.stateCalls)-1]
}

func (f *fakeRooms) lastDetail(t *testing.T) string {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.detailCalls) == 0 {
		t.Fatal("Rooms.Snapshot 未被调用")
	}
	return f.detailCalls[len(f.detailCalls)-1]
}

func (f *fakeRooms) setList(rooms []*api.Room) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.list = rooms
}

func (f *fakeRooms) setFailure(err *api.Error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failure = err
}

// fakeWS 是 WebSocket 处理器的替身：只记录被访问的路径。
type fakeWS struct {
	mu    sync.Mutex
	paths []string
}

func (f *fakeWS) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	f.paths = append(f.paths, r.URL.Path)
	f.mu.Unlock()
	w.WriteHeader(http.StatusOK)
}

func (f *fakeWS) hit(t *testing.T) []string {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.paths...)
}

// testEnv 是被测 server 与其替身的集合。
type testEnv struct {
	t        *testing.T
	handler  http.Handler
	server   *httptest.Server
	sessions *session.Store
	rooms    *fakeRooms
	ws       *fakeWS
	player   session.Session
}

// newTestEnv 组装一套带内存替身的被测服务；退出时关闭。
func newTestEnv(t *testing.T, cfg config.Config) *testEnv {
	t.Helper()
	sessions := session.NewStore()
	player, err := sessions.Create("灵梦控")
	if err != nil {
		t.Fatalf("创建测试会话失败：%v", err)
	}
	rooms := &fakeRooms{
		room:  sampleRoom(player.PlayerID),
		state: sampleState(player.PlayerID),
		list:  []*api.Room{sampleRoom(player.PlayerID)},
	}
	ws := &fakeWS{}
	handler := New(Deps{
		Config:   cfg,
		Sessions: sessions,
		Rooms:    rooms,
		WS:       ws,
		Logger:   zap.NewNop(),
		Now:      func() time.Time { return fixedTime },
	})
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	return &testEnv{t: t, handler: handler, server: server, sessions: sessions, rooms: rooms, ws: ws, player: player}
}

// sampleRoom 造一个房主为 hostID 的房间快照。
func sampleRoom(hostID string) *api.Room {
	return &api.Room{
		RoomID:       "r-1a2b",
		Name:         "周末局",
		Phase:        api.PhaseWaiting,
		HostPlayerID: hostID,
		MaxPlayers:   8,
		IsPublic:     true,
		Players:      []api.RoomPlayer{{PlayerID: hostID, Name: "灵梦控", Seat: 0, Online: true}},
		Ruleset:      json.RawMessage(`{"mode":"normal"}`),
		CreatedAt:    fixedTime,
	}
}

// sampleState 造一份对局状态。
func sampleState(playerID string) *api.RoomState {
	return &api.RoomState{
		Room:    sampleRoom(playerID),
		Seq:     7,
		State:   json.RawMessage(`{"phase":"running"}`),
		Private: json.RawMessage(`{"role_card":"reimu"}`),
		Pending: json.RawMessage(`null`),
		Events:  json.RawMessage(`[{"seq":8,"type":"move"}]`),
	}
}

// reqOpts 描述一个请求的可选项。
type reqOpts struct {
	token  string // Authorization: Bearer <token>；为空表示不带鉴权头
	origin string // Origin 头
	acrm   string // Access-Control-Request-Method（预检）
	body   string // 请求体；为空表示无请求体
}

// result 是一次请求的结果。
type result struct {
	status int
	header http.Header
	body   []byte
}

// envelope 是测试侧解析出的响应信封（Data 保留原始字节便于逐字段断言）。
type envelope struct {
	OK    bool            `json:"ok"`
	Data  json.RawMessage `json:"data"`
	Error *api.Error      `json:"error"`
}

// do 通过真实 HTTP 连接发一个请求。
func (e *testEnv) do(method, path string, opts reqOpts) result {
	e.t.Helper()
	req := e.newRequest(method, path, opts)
	resp, err := e.server.Client().Do(req)
	if err != nil {
		e.t.Fatalf("%s %s：请求失败 %v", method, path, err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		e.t.Fatalf("%s %s：读响应失败 %v", method, path, err)
	}
	return result{status: resp.StatusCode, header: resp.Header.Clone(), body: body}
}

// doDirect 直接调用 handler（不经真实网络），用于服务器会提前关闭连接的场景。
func (e *testEnv) doDirect(method, path string, opts reqOpts) result {
	e.t.Helper()
	recorder := httptest.NewRecorder()
	e.handler.ServeHTTP(recorder, e.newRequest(method, path, opts))
	return result{status: recorder.Code, header: recorder.Header().Clone(), body: recorder.Body.Bytes()}
}

func (e *testEnv) newRequest(method, path string, opts reqOpts) *http.Request {
	e.t.Helper()
	var body io.Reader
	if opts.body != "" {
		body = strings.NewReader(opts.body)
	}
	req, err := http.NewRequest(method, e.server.URL+path, body)
	if err != nil {
		e.t.Fatalf("构造请求失败：%v", err)
	}
	if opts.token != "" {
		req.Header.Set("Authorization", "Bearer "+opts.token)
	}
	if opts.origin != "" {
		req.Header.Set("Origin", opts.origin)
	}
	if opts.acrm != "" {
		req.Header.Set("Access-Control-Request-Method", opts.acrm)
	}
	if opts.body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	return req
}

// requireStatus 断言状态码。
func (res result) requireStatus(t *testing.T, want int) {
	t.Helper()
	if res.status != want {
		t.Fatalf("状态码 = %d，期望 %d（body=%s）", res.status, want, res.body)
	}
}

// requireError 断言失败信封的错误码。
func (res result) requireError(t *testing.T, code string) envelope {
	t.Helper()
	var env envelope
	if err := json.Unmarshal(res.body, &env); err != nil {
		t.Fatalf("响应不是 JSON 信封：%v（body=%s）", err, res.body)
	}
	if env.OK {
		t.Fatalf("期望失败信封，实际 ok=true（body=%s）", res.body)
	}
	if env.Error == nil {
		t.Fatalf("失败信封缺少 error 字段（body=%s）", res.body)
	}
	if env.Error.Code != code {
		t.Fatalf("错误码 = %q，期望 %q（body=%s）", env.Error.Code, code, res.body)
	}
	return env
}

// requireData 断言成功信封并返回 data 原文。
func (res result) requireData(t *testing.T) json.RawMessage {
	t.Helper()
	var env envelope
	if err := json.Unmarshal(res.body, &env); err != nil {
		t.Fatalf("响应不是 JSON 信封：%v（body=%s）", err, res.body)
	}
	if !env.OK {
		t.Fatalf("期望成功信封，实际 ok=false（body=%s）", res.body)
	}
	return env.Data
}

func TestHealthzNeedsNoAuthAndHasNoEnvelope(t *testing.T) {
	env := newTestEnv(t, config.Config{})

	res := env.do(http.MethodGet, "/healthz", reqOpts{})

	res.requireStatus(t, http.StatusOK)
	if got := string(res.body); got != "{\"status\":\"ok\"}\n" {
		t.Fatalf("body = %q，期望 {\"status\":\"ok\"}", got)
	}
	if got := res.header.Get("Content-Type"); got != "application/json; charset=utf-8" {
		t.Fatalf("Content-Type = %q", got)
	}
}

func TestVersionNeedsNoAuth(t *testing.T) {
	env := newTestEnv(t, config.Config{})

	res := env.do(http.MethodGet, "/api/v1/version", reqOpts{})

	res.requireStatus(t, http.StatusOK)
	var version api.Version
	if err := json.Unmarshal(res.requireData(t), &version); err != nil {
		t.Fatalf("解析 version 失败：%v", err)
	}
	want := api.Version{Server: ServerVersion, FrontendProtocol: api.FrontendProtocol, CoreProtocol: api.CoreProtocol}
	if version != want {
		t.Fatalf("version = %+v，期望 %+v", version, want)
	}
}

func TestCreateSession(t *testing.T) {
	env := newTestEnv(t, config.Config{})

	res := env.do(http.MethodPost, "/api/v1/sessions", reqOpts{body: `{"name":"  妖梦  "}`})

	res.requireStatus(t, http.StatusOK)
	if got := res.header.Get("Cache-Control"); got != "no-store" {
		t.Fatalf("含 token 的响应 Cache-Control = %q", got)
	}
	var created api.Session
	if err := json.Unmarshal(res.requireData(t), &created); err != nil {
		t.Fatalf("解析 session 失败：%v", err)
	}
	if created.PlayerID == "" || created.Token == "" {
		t.Fatalf("会话缺少 id/token：%+v", created)
	}
	if created.Name != "妖梦" {
		t.Fatalf("name = %q，期望去掉首尾空白后的 妖梦", created.Name)
	}
	if created.ExpiresAt != nil {
		t.Fatalf("expires_at = %v，v1 游客 token 应为 null（docs/server.md）", created.ExpiresAt)
	}
	if !strings.Contains(string(res.body), `"expires_at":null`) {
		t.Fatalf("响应应显式包含 expires_at:null：%s", res.body)
	}
	if _, ok := env.sessions.Get(created.Token); !ok {
		t.Fatal("新建的 token 未进入会话表")
	}
}

func TestCreateSessionInvalidBody(t *testing.T) {
	env := newTestEnv(t, config.Config{})

	cases := map[string]string{
		"名字为空":    `{"name":""}`,
		"名字全空白":   `{"name":"   "}`,
		"名字过长":    `{"name":"` + strings.Repeat("猫", session.NameMaxRunes+1) + `"}`,
		"缺少请求体":   ``,
		"JSON 非法": `{"name":`,
		"多余字段":    `{"name":"妖梦","player_id":"p-evil"}`,
	}
	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			res := env.do(http.MethodPost, "/api/v1/sessions", reqOpts{body: body})
			res.requireStatus(t, http.StatusBadRequest)
			res.requireError(t, api.CodeBadMessage)
		})
	}
}

func TestProtectedRoutesRejectBadToken(t *testing.T) {
	env := newTestEnv(t, config.Config{})

	routes := []struct{ method, path, body string }{
		{http.MethodGet, "/api/v1/rooms", ""},
		{http.MethodPost, "/api/v1/rooms", `{"name":"周末局"}`},
		{http.MethodGet, "/api/v1/rooms/r-1a2b", ""},
		{http.MethodPost, "/api/v1/rooms/r-1a2b/join", ""},
		{http.MethodPost, "/api/v1/rooms/r-1a2b/leave", ""},
		{http.MethodPost, "/api/v1/rooms/r-1a2b/ready", `{"ready":true}`},
		{http.MethodPut, "/api/v1/rooms/r-1a2b/bots", `{"count":2}`},
		{http.MethodPost, "/api/v1/rooms/r-1a2b/start", ""},
		{http.MethodGet, "/api/v1/rooms/r-1a2b/state", ""},
	}
	for _, route := range routes {
		t.Run(route.method+" "+route.path, func(t *testing.T) {
			for _, token := range []string{"", "tk_unknown"} {
				res := env.do(route.method, route.path, reqOpts{token: token, body: route.body})
				res.requireStatus(t, http.StatusUnauthorized)
				res.requireError(t, api.CodeUnauthorized)
				if strings.Contains(string(res.body), env.player.Token) {
					t.Fatalf("401 响应回显了 token：%s", res.body)
				}
			}
		})
	}
	if got := env.rooms.callCount(); got != 0 {
		t.Fatalf("未鉴权的请求不应触达房间管理器，实际调用 %d 次", got)
	}
}

func TestWrongMethodOnKnownPath(t *testing.T) {
	env := newTestEnv(t, config.Config{})

	cases := []struct{ method, path, allow string }{
		{http.MethodPost, "/healthz", "GET, HEAD"},
		{http.MethodGet, "/api/v1/sessions", "POST"},
		{http.MethodDelete, "/api/v1/rooms", "GET, HEAD, POST"},
		{http.MethodDelete, "/api/v1/rooms/r-1a2b", "GET, HEAD"},
		{http.MethodPut, "/api/v1/rooms/r-1a2b/join", "POST"},
		{http.MethodPost, "/api/v1/rooms/r-1a2b/state", "GET, HEAD"},
		{http.MethodPost, "/api/v1/rooms/r-1a2b/bots", "PUT"},
		{http.MethodPost, "/api/v1/ws", "GET, HEAD"},
	}
	for _, tc := range cases {
		t.Run(tc.method+" "+tc.path, func(t *testing.T) {
			res := env.do(tc.method, tc.path, reqOpts{token: env.player.Token})
			res.requireStatus(t, http.StatusMethodNotAllowed)
			res.requireError(t, api.CodeBadMessage)
			if got := res.header.Get("Allow"); got != tc.allow {
				t.Fatalf("Allow = %q, want %q", got, tc.allow)
			}
		})
	}
}

func TestUnknownPathReturnsJSON(t *testing.T) {
	env := newTestEnv(t, config.Config{})
	for _, method := range []string{http.MethodGet, http.MethodOptions} {
		res := env.do(method, "/api/v1/rooms/r-1a2b/unknown", reqOpts{origin: env.server.URL})
		res.requireStatus(t, http.StatusNotFound)
		res.requireError(t, api.CodeBadMessage)
		if got := res.header.Get("Content-Type"); !strings.HasPrefix(got, "application/json") {
			t.Fatalf("404 Content-Type = %q", got)
		}
	}
}

func TestListRooms(t *testing.T) {
	env := newTestEnv(t, config.Config{})

	res := env.do(http.MethodGet, "/api/v1/rooms", reqOpts{token: env.player.Token})

	res.requireStatus(t, http.StatusOK)
	var payload struct {
		Rooms []api.Room `json:"rooms"`
	}
	if err := json.Unmarshal(res.requireData(t), &payload); err != nil {
		t.Fatalf("解析房间列表失败：%v", err)
	}
	if len(payload.Rooms) != 1 || payload.Rooms[0].RoomID != "r-1a2b" {
		t.Fatalf("房间列表 = %+v", payload.Rooms)
	}
	if payload.Rooms[0].CreatedAt != fixedTime {
		t.Fatalf("created_at = %v，应原样透传", payload.Rooms[0].CreatedAt)
	}

	env.rooms.setList(nil)
	res = env.do(http.MethodGet, "/api/v1/rooms", reqOpts{token: env.player.Token})
	res.requireStatus(t, http.StatusOK)
	if got := string(res.requireData(t)); got != `{"rooms":[]}` {
		t.Fatalf("空列表 data = %s，期望 {\"rooms\":[]}", got)
	}
}

func TestCreateRoomDefaults(t *testing.T) {
	env := newTestEnv(t, config.Config{})

	res := env.do(http.MethodPost, "/api/v1/rooms", reqOpts{token: env.player.Token, body: `{"name":"周末局"}`})

	res.requireStatus(t, http.StatusOK)
	var created api.Room
	if err := json.Unmarshal(res.requireData(t), &created); err != nil {
		t.Fatalf("解析房间失败：%v", err)
	}
	if created.RoomID != "r-1a2b" {
		t.Fatalf("room_id = %q", created.RoomID)
	}
	call := env.rooms.lastCreate(t)
	if call.hostPlayerID != env.player.PlayerID {
		t.Fatalf("房主 = %q，期望 token 对应的 %q", call.hostPlayerID, env.player.PlayerID)
	}
	if call.name != "周末局" || call.maxPlayers != defaultRoomPlayers || !call.isPublic {
		t.Fatalf("创建参数 = %+v，期望默认 max_players=8 / is_public=true", call)
	}
	if call.ruleset != nil {
		t.Fatalf("未指定 ruleset 时应传 nil，实际 %s", call.ruleset)
	}
	if call.seed != nil {
		t.Fatalf("未指定 seed 时应传 nil，实际 %v", *call.seed)
	}
}

func TestCreateRoomForwardsRulesetVerbatim(t *testing.T) {
	env := newTestEnv(t, config.Config{})
	ruleset := `{"mode":"normal","abilities":true,"reveal_condition":false,"short_time":false,"no_deck_refill":false,"hime_kome_adjust":false,"extension":{"key":42}}`

	res := env.do(http.MethodPost, "/api/v1/rooms", reqOpts{
		token: env.player.Token,
		body:  `{"name":" 周末局 ","max_players":3,"is_public":false,"ruleset":` + ruleset + `,"seed":12345}`,
	})

	res.requireStatus(t, http.StatusOK)
	call := env.rooms.lastCreate(t)
	if call.name != "周末局" {
		t.Fatalf("房间名 = %q，应去掉首尾空白", call.name)
	}
	if call.maxPlayers != 3 || call.isPublic {
		t.Fatalf("创建参数 = %+v，期望 max_players=3 / is_public=false", call)
	}
	if string(call.ruleset) != ruleset {
		t.Fatalf("ruleset 未原样转发：%s", call.ruleset)
	}
	if call.seed == nil || *call.seed != 12345 {
		t.Fatalf("seed 未透传：%v", call.seed)
	}

	// 上界 8、ruleset 为 null 也应接受（null 视作未指定）。
	res = env.do(http.MethodPost, "/api/v1/rooms", reqOpts{
		token: env.player.Token,
		body:  `{"name":"上限局","max_players":8,"ruleset":null}`,
	})
	res.requireStatus(t, http.StatusOK)
	if call := env.rooms.lastCreate(t); call.maxPlayers != 8 || call.ruleset != nil {
		t.Fatalf("创建参数 = %+v", call)
	}
}

func TestCreateRoomValidation(t *testing.T) {
	cases := map[string]string{
		"房间名缺失":        `{}`,
		"房间名为空":        `{"name":""}`,
		"房间名全空白":       `{"name":"   "}`,
		"房间名过长":        `{"name":"` + strings.Repeat("猫", roomNameMaxRunes+1) + `"}`,
		"人数低于下限":       `{"name":"周末局","max_players":2}`,
		"人数高于上限":       `{"name":"周末局","max_players":9}`,
		"ruleset 不是对象": `{"name":"周末局","ruleset":[1,2]}`,
		"ruleset 是标量":  `{"name":"周末局","ruleset":"normal"}`,
		"模式未知":         `{"name":"周末局","ruleset":{"mode":"custom"}}`,
		"模式类型错误":       `{"name":"周末局","ruleset":{"mode":42}}`,
		"模式显式为空":       `{"name":"周末局","ruleset":{"mode":null}}`,
		"能力开关为字符串":     `{"name":"周末局","ruleset":{"abilities":"false"}}`,
		"公开条件开关为数字":    `{"name":"周末局","ruleset":{"reveal_condition":1}}`,
		"短时开关为对象":      `{"name":"周末局","ruleset":{"short_time":{}}}`,
		"禁补牌开关为空":      `{"name":"周末局","ruleset":{"no_deck_refill":null}}`,
		"变体开关为数组":      `{"name":"周末局","ruleset":{"hime_kome_adjust":[]}}`,
		"未知字段":         `{"name":"周末局","mode":"normal"}`,
		"缺少请求体":        ``,
		"JSON 非法":      `{"name":`,
		"多个 JSON 值":    `{"name":"周末局"}{"name":"另一局"}`,
	}
	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			env := newTestEnv(t, config.Config{})
			res := env.do(http.MethodPost, "/api/v1/rooms", reqOpts{token: env.player.Token, body: body})
			res.requireStatus(t, http.StatusBadRequest)
			res.requireError(t, api.CodeBadMessage)
			if got := env.rooms.callCount(); got != 0 {
				t.Fatalf("非法请求不应触达房间管理器，实际调用 %d 次", got)
			}
		})
	}
}

func TestRoomDetailJoinLeaveStart(t *testing.T) {
	env := newTestEnv(t, config.Config{})
	authed := reqOpts{token: env.player.Token}

	res := env.do(http.MethodGet, "/api/v1/rooms/r-1a2b", authed)
	res.requireStatus(t, http.StatusOK)
	if got := env.rooms.lastDetail(t); got != "r-1a2b" {
		t.Fatalf("Snapshot 收到 room_id = %q", got)
	}
	var room api.Room
	if err := json.Unmarshal(res.requireData(t), &room); err != nil {
		t.Fatalf("解析房间失败：%v", err)
	}
	if room.RoomID != "r-1a2b" || room.HostPlayerID != env.player.PlayerID {
		t.Fatalf("房间快照 = %+v", room)
	}

	for _, tc := range []struct {
		action string
		calls  func(*fakeRooms, *testing.T) roomCall
	}{
		{"join", (*fakeRooms).lastJoin},
		{"leave", func(f *fakeRooms, t *testing.T) roomCall {
			f.mu.Lock()
			defer f.mu.Unlock()
			if len(f.leaveCalls) == 0 {
				t.Fatal("Rooms.Leave 未被调用")
			}
			return f.leaveCalls[len(f.leaveCalls)-1]
		}},
		{"start", func(f *fakeRooms, t *testing.T) roomCall {
			f.mu.Lock()
			defer f.mu.Unlock()
			if len(f.startCalls) == 0 {
				t.Fatal("Rooms.Start 未被调用")
			}
			return f.startCalls[len(f.startCalls)-1]
		}},
	} {
		t.Run(tc.action, func(t *testing.T) {
			// 空对象体也接受（docs/server.md 里这些接口没有请求体）。
			res := env.do(http.MethodPost, "/api/v1/rooms/r-1a2b/"+tc.action, reqOpts{token: env.player.Token, body: `{}`})
			res.requireStatus(t, http.StatusOK)
			call := tc.calls(env.rooms, t)
			if call.roomID != "r-1a2b" || call.playerID != env.player.PlayerID {
				t.Fatalf("调用参数 = %+v，期望 room_id=r-1a2b / player_id=%s", call, env.player.PlayerID)
			}
		})
	}
}

func TestRoomErrorsMapToHTTPStatus(t *testing.T) {
	cases := []struct {
		code   string
		status int
	}{
		{api.CodeRoomNotFound, http.StatusNotFound},
		{api.CodeNotHost, http.StatusForbidden},
		{api.CodeForbidden, http.StatusForbidden},
		{api.CodeRoomFull, http.StatusConflict},
		{api.CodeRoomNotReady, http.StatusConflict},
		{api.CodeAlreadyInRoom, http.StatusConflict},
		{api.CodeNotInRoom, http.StatusConflict},
		{api.CodeRoomStarted, http.StatusConflict},
		{api.CodeProtocolVersionMismatch, http.StatusUpgradeRequired},
		{api.CodeInternal, http.StatusInternalServerError},
	}
	for _, tc := range cases {
		t.Run(tc.code, func(t *testing.T) {
			env := newTestEnv(t, config.Config{})
			env.rooms.setFailure(api.NewError(tc.code, "底层原因 secret-细节"))

			res := env.do(http.MethodGet, "/api/v1/rooms/r-1a2b", reqOpts{token: env.player.Token})

			res.requireStatus(t, tc.status)
			env2 := res.requireError(t, tc.code)
			if tc.code == api.CodeInternal {
				if strings.Contains(env2.Error.Message, "secret-细节") {
					t.Fatalf("INTERNAL 不应透传细节：%s", env2.Error.Message)
				}
				return
			}
			if env2.Error.Message != "底层原因 secret-细节" {
				t.Fatalf("message = %q，应原样透传房间管理器的原因", env2.Error.Message)
			}
		})
	}
}

func TestRoomStateSinceSeq(t *testing.T) {
	env := newTestEnv(t, config.Config{})

	res := env.do(http.MethodGet, "/api/v1/rooms/r-1a2b/state", reqOpts{token: env.player.Token})
	res.requireStatus(t, http.StatusOK)
	if call := env.rooms.lastState(t); call.sinceSeq != nil {
		t.Fatalf("未传 since_seq 时应传 nil，实际 %d", *call.sinceSeq)
	}
	var state api.RoomState
	if err := json.Unmarshal(res.requireData(t), &state); err != nil {
		t.Fatalf("解析状态失败：%v", err)
	}
	if state.Seq != 7 || state.Room == nil || state.Room.RoomID != "r-1a2b" {
		t.Fatalf("状态未原样返回：%+v", state)
	}
	if string(state.Events) != `[{"seq":8,"type":"move"}]` {
		t.Fatalf("events = %s，应原样返回", state.Events)
	}

	for _, tc := range []struct {
		query string
		want  int64
	}{
		{"?since_seq=42", 42},
		{"?since_seq=0", 0},
		{"?since_seq=-1", -1},
	} {
		res := env.do(http.MethodGet, "/api/v1/rooms/r-1a2b/state"+tc.query, reqOpts{token: env.player.Token})
		res.requireStatus(t, http.StatusOK)
		call := env.rooms.lastState(t)
		if call.sinceSeq == nil || *call.sinceSeq != tc.want {
			t.Fatalf("%s：since_seq 传参 = %v，期望 %d", tc.query, call.sinceSeq, tc.want)
		}
	}

	before := env.rooms.callCount()
	for _, query := range []string{
		"?since_seq=abc", "?since_seq=", "?since_seq=1.5", "?since_seq=1&since_seq=2",
		"?since_seq=%zz", "?since_seq=1&since_seq=%", "?since_seq=2;foo=bar",
		"?since_seq=9223372036854775808",
	} {
		res := env.do(http.MethodGet, "/api/v1/rooms/r-1a2b/state"+query, reqOpts{token: env.player.Token})
		res.requireStatus(t, http.StatusBadRequest)
		res.requireError(t, api.CodeBadMessage)
	}
	if got := env.rooms.callCount(); got != before {
		t.Fatalf("非法 since_seq 不应触达房间管理器（%d != %d）", got, before)
	}
}

func TestPlayerIdentityComesOnlyFromToken(t *testing.T) {
	env := newTestEnv(t, config.Config{})

	// 查询串里的 player_id 被忽略。
	res := env.do(http.MethodPost, "/api/v1/rooms/r-1a2b/join?player_id=p-evil", reqOpts{token: env.player.Token})
	res.requireStatus(t, http.StatusOK)
	if call := env.rooms.lastJoin(t); call.playerID != env.player.PlayerID {
		t.Fatalf("player_id = %q，身份必须来自 token（%q）", call.playerID, env.player.PlayerID)
	}

	// 请求体里的 player_id 直接被严格解码拒绝。
	res = env.do(http.MethodPost, "/api/v1/rooms/r-1a2b/join", reqOpts{token: env.player.Token, body: `{"player_id":"p-evil"}`})
	res.requireStatus(t, http.StatusBadRequest)
	res.requireError(t, api.CodeBadMessage)

	res = env.do(http.MethodPost, "/api/v1/rooms", reqOpts{token: env.player.Token, body: `{"name":"周末局","host_player_id":"p-evil"}`})
	res.requireStatus(t, http.StatusBadRequest)
	res.requireError(t, api.CodeBadMessage)

	if got := env.rooms.callCount(); got != 1 {
		t.Fatalf("被拒绝的请求不应触达房间管理器，实际调用 %d 次", got)
	}
}

func TestBodySizeLimit(t *testing.T) {
	env := newTestEnv(t, config.Config{})

	// bodyOfSize 造一个恰好 size 字节的合法创建房间请求（用 ruleset 里的 pad 字段撑长度）。
	bodyOfSize := func(size int) string {
		const prefix = `{"name":"x","ruleset":{"pad":"`
		const suffix = `"}}`
		return prefix + strings.Repeat("a", size-len(prefix)-len(suffix)) + suffix
	}

	// 恰好等于上限：可用。
	res := env.doDirect(http.MethodPost, "/api/v1/rooms", reqOpts{token: env.player.Token, body: bodyOfSize(MaxBodyBytes)})
	res.requireStatus(t, http.StatusOK)
	if call := env.rooms.lastCreate(t); len(call.ruleset) == 0 {
		t.Fatal("ruleset 未被转发")
	}

	// 超出一字节：BAD_MESSAGE（直接调用 handler，断言命中的是「体积超限」分支）。
	res = env.doDirect(http.MethodPost, "/api/v1/rooms", reqOpts{token: env.player.Token, body: bodyOfSize(MaxBodyBytes + 1)})
	res.requireStatus(t, http.StatusBadRequest)
	envlp := res.requireError(t, api.CodeBadMessage)
	if !strings.Contains(envlp.Error.Message, "请求体过大") {
		t.Fatalf("message = %q，期望命中体积超限分支", envlp.Error.Message)
	}

	// 走真实连接：服务器可能提前关闭连接，但状态码与信封仍须正确。
	res = env.do(http.MethodPost, "/api/v1/rooms", reqOpts{token: env.player.Token, body: bodyOfSize(MaxBodyBytes + 1)})
	res.requireStatus(t, http.StatusBadRequest)
	res.requireError(t, api.CodeBadMessage)

	// 会话接口同样受限。
	res = env.doDirect(http.MethodPost, "/api/v1/sessions", reqOpts{body: bodyOfSize(MaxBodyBytes + 1)})
	res.requireStatus(t, http.StatusBadRequest)
	res.requireError(t, api.CodeBadMessage)

	if got := env.rooms.callCount(); got != 1 {
		t.Fatalf("只有上限内的请求应触达房间管理器，实际调用 %d 次", got)
	}
}

func TestAllowlistedCrossOrigin(t *testing.T) {
	env := newTestEnv(t, config.Config{AllowedOrigins: []string{"http://front.example"}})

	res := env.do(http.MethodGet, "/api/v1/version", reqOpts{origin: "http://front.example"})
	res.requireStatus(t, http.StatusOK)
	if got := res.header.Get("Access-Control-Allow-Origin"); got != "http://front.example" {
		t.Fatalf("Access-Control-Allow-Origin = %q", got)
	}
	if got := res.header.Values("Access-Control-Allow-Origin"); len(got) != 1 {
		t.Fatalf("CORS 头重复：%v", got)
	}
	if !strings.Contains(strings.Join(res.header.Values("Vary"), ","), "Origin") {
		t.Fatalf("缺少 Vary: Origin（%v）", res.header.Values("Vary"))
	}

	res = env.do(http.MethodGet, "/api/v1/rooms", reqOpts{token: env.player.Token, origin: "http://front.example"})
	res.requireStatus(t, http.StatusOK)
	if got := res.header.Get("Access-Control-Allow-Origin"); got != "http://front.example" {
		t.Fatalf("鉴权接口缺少 CORS 头：%q", got)
	}
}

func TestPreflightForAllowlistedOrigin(t *testing.T) {
	env := newTestEnv(t, config.Config{AllowedOrigins: []string{"http://front.example"}})

	// 预检不带 Authorization：不能被 401 拦下。
	res := env.do(http.MethodOptions, "/api/v1/rooms/r-1a2b/bots", reqOpts{origin: "http://front.example", acrm: http.MethodPut})

	res.requireStatus(t, http.StatusNoContent)
	if len(res.body) != 0 {
		t.Fatalf("预检响应体应为空，实际 %s", res.body)
	}
	header := res.header
	if got := header.Get("Access-Control-Allow-Origin"); got != "http://front.example" {
		t.Fatalf("Access-Control-Allow-Origin = %q", got)
	}
	if got := header.Get("Access-Control-Allow-Methods"); got != "GET, POST, PUT, OPTIONS" {
		t.Fatalf("Access-Control-Allow-Methods = %q", got)
	}
	if got := header.Get("Access-Control-Allow-Headers"); got != "Authorization, Content-Type" {
		t.Fatalf("Access-Control-Allow-Headers = %q", got)
	}
	if got := header.Values("Access-Control-Allow-Origin"); len(got) != 1 {
		t.Fatalf("CORS 头重复：%v", got)
	}

	res = env.do(http.MethodPut, "/api/v1/rooms/r-1a2b/bots", reqOpts{
		origin: "http://front.example", token: env.player.Token, body: `{"count":2}`,
	})
	res.requireStatus(t, http.StatusOK)
	if res.header.Get("Access-Control-Allow-Origin") != "http://front.example" || env.rooms.lastBot(t).count != 2 {
		t.Fatalf("跨域调整 bot 失败：%s", res.body)
	}
}

func TestSameOriginAndNoOriginGetNoCORSHeaders(t *testing.T) {
	env := newTestEnv(t, config.Config{AllowedOrigins: []string{"http://front.example"}})
	host := strings.TrimPrefix(env.server.URL, "http://")

	for _, origin := range []string{"", "http://" + host} {
		res := env.do(http.MethodGet, "/api/v1/version", reqOpts{origin: origin})
		res.requireStatus(t, http.StatusOK)
		if got := res.header.Get("Access-Control-Allow-Origin"); got != "" {
			t.Fatalf("Origin=%q 时不应有 CORS 头，实际 %q", origin, got)
		}
		if got := res.header.Get("Vary"); got != "Origin" {
			t.Fatalf("Origin=%q 时 Vary = %q", origin, got)
		}
	}
}

func TestRejectedOrigin(t *testing.T) {
	env := newTestEnv(t, config.Config{AllowedOrigins: []string{"http://front.example"}})

	// 写操作直接 403，且不触达房间管理器。
	res := env.do(http.MethodPost, "/api/v1/rooms", reqOpts{
		token:  env.player.Token,
		origin: "http://evil.example",
		body:   `{"name":"周末局"}`,
	})
	res.requireStatus(t, http.StatusForbidden)
	res.requireError(t, api.CodeForbidden)
	if got := env.rooms.callCount(); got != 0 {
		t.Fatalf("被拒绝的跨域写请求不应触达房间管理器，实际调用 %d 次", got)
	}

	// 预检同样 403。
	res = env.do(http.MethodOptions, "/api/v1/rooms", reqOpts{origin: "http://evil.example", acrm: http.MethodPost})
	res.requireStatus(t, http.StatusForbidden)
	res.requireError(t, api.CodeForbidden)

	// 同名主机不能冒用另一种协议，即使是只读请求也不能触达私人状态。
	for _, origin := range []string{"http://evil.example", "https" + strings.TrimPrefix(env.server.URL, "http"), "null"} {
		res = env.do(http.MethodGet, "/api/v1/rooms/r-1a2b/state", reqOpts{origin: origin, token: env.player.Token})
		res.requireStatus(t, http.StatusForbidden)
		res.requireError(t, api.CodeForbidden)
		if got := res.header.Get("Access-Control-Allow-Origin"); got != "" {
			t.Fatalf("被拒绝的来源不应拿到 CORS 头，实际 %q", got)
		}
	}
	if got := env.rooms.callCount(); got != 0 {
		t.Fatalf("被拒绝的来源触达了房间管理器 %d 次", got)
	}
}

func TestWebSocketPathIsMounted(t *testing.T) {
	env := newTestEnv(t, config.Config{})

	res := env.do(http.MethodGet, "/api/v1/ws", reqOpts{})

	res.requireStatus(t, http.StatusOK)
	if hits := env.ws.hit(t); len(hits) != 1 || hits[0] != "/api/v1/ws" {
		t.Fatalf("WS 处理器未被挂载到 /api/v1/ws：%v", hits)
	}
}

func TestMissingWebSocketHandler(t *testing.T) {
	handler := New(Deps{Config: config.Config{}, Sessions: session.NewStore(), Rooms: &fakeRooms{}})
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/api/v1/ws", nil))
	if recorder.Code != http.StatusInternalServerError {
		t.Fatalf("未注入 WS 处理器时状态码 = %d", recorder.Code)
	}
	var env envelope
	if err := json.Unmarshal(recorder.Body.Bytes(), &env); err != nil {
		t.Fatalf("响应不是 JSON 信封：%v", err)
	}
	if env.Error == nil || env.Error.Code != api.CodeInternal {
		t.Fatalf("错误 = %+v", env.Error)
	}
}

func TestMissingDependenciesFailClosed(t *testing.T) {
	handler := New(Deps{})

	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/api/v1/rooms", nil))

	if recorder.Code != http.StatusInternalServerError {
		t.Fatalf("缺依赖时状态码 = %d，期望 500（而不是 panic）", recorder.Code)
	}
}

func TestResponsesAndLogsNeverLeakToken(t *testing.T) {
	sessions := session.NewStore()
	player, err := sessions.Create("灵梦控")
	if err != nil {
		t.Fatalf("创建测试会话失败：%v", err)
	}
	core, logs := observer.New(zap.DebugLevel)
	env := newTestEnvWithLogger(t, config.Config{}, sessions, player, zap.New(core))

	for _, path := range []string{"/api/v1/rooms", "/api/v1/rooms/r-1a2b", "/api/v1/rooms/r-1a2b/state"} {
		res := env.do(http.MethodGet, path, reqOpts{token: player.Token})
		res.requireStatus(t, http.StatusOK)
		if got := res.header.Get("Cache-Control"); got != "no-store" {
			t.Fatalf("%s Cache-Control = %q", path, got)
		}
		if strings.Contains(string(res.body), player.Token) {
			t.Fatalf("%s 的响应回显了 token：%s", path, res.body)
		}
		if strings.Contains(string(res.header.Get("Authorization")), player.Token) {
			t.Fatalf("%s 的响应头回显了 token", path)
		}
	}
	for _, entry := range logs.All() {
		if strings.Contains(entry.Message, player.Token) {
			t.Fatalf("日志泄漏 token：%s", entry.Message)
		}
		for _, field := range entry.Context {
			if strings.Contains(field.String, player.Token) {
				t.Fatalf("日志字段 %s 泄漏 token", field.Key)
			}
		}
	}
	if logs.Len() == 0 {
		t.Fatal("访问日志未产生任何记录")
	}
}

// newTestEnvWithLogger 与 newTestEnv 相同，但复用给定的会话表与日志器。
func newTestEnvWithLogger(t *testing.T, cfg config.Config, sessions *session.Store, player session.Session, logger *zap.Logger) *testEnv {
	t.Helper()
	rooms := &fakeRooms{room: sampleRoom(player.PlayerID), state: sampleState(player.PlayerID)}
	ws := &fakeWS{}
	handler := New(Deps{
		Config:   cfg,
		Sessions: sessions,
		Rooms:    rooms,
		WS:       ws,
		Logger:   logger,
		Now:      func() time.Time { return fixedTime },
	})
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	return &testEnv{t: t, handler: handler, server: server, sessions: sessions, rooms: rooms, ws: ws, player: player}
}

// copyInt64 复制整型指针，避免替身与处理器共享同一块内存。
func copyInt64(value *int64) *int64 {
	if value == nil {
		return nil
	}
	copied := *value
	return &copied
}

// TestReadyRoom 覆盖 POST /api/v1/rooms/{id}/ready 的请求校验与转发。
func TestReadyRoom(t *testing.T) {
	env := newTestEnv(t, config.Config{})

	t.Run("设置准备", func(t *testing.T) {
		res := env.do(http.MethodPost, "/api/v1/rooms/r-1a2b/ready",
			reqOpts{token: env.player.Token, body: `{"ready":true}`})
		res.requireStatus(t, http.StatusOK)
		call := env.rooms.lastReady(t)
		if call.roomID != "r-1a2b" || call.playerID != env.player.PlayerID || !call.ready {
			t.Fatalf("调用参数 = %+v，期望 room_id=r-1a2b / player_id=%s / ready=true", call, env.player.PlayerID)
		}
	})

	t.Run("取消准备", func(t *testing.T) {
		res := env.do(http.MethodPost, "/api/v1/rooms/r-1a2b/ready",
			reqOpts{token: env.player.Token, body: `{"ready":false}`})
		res.requireStatus(t, http.StatusOK)
		if call := env.rooms.lastReady(t); call.ready {
			t.Fatalf("ready 应为 false，实际 %+v", call)
		}
	})

	t.Run("缺少 ready 字段", func(t *testing.T) {
		res := env.do(http.MethodPost, "/api/v1/rooms/r-1a2b/ready",
			reqOpts{token: env.player.Token, body: `{}`})
		res.requireStatus(t, http.StatusBadRequest)
		res.requireError(t, api.CodeBadMessage)
	})

	t.Run("未鉴权", func(t *testing.T) {
		res := env.do(http.MethodPost, "/api/v1/rooms/r-1a2b/ready", reqOpts{body: `{"ready":true}`})
		res.requireStatus(t, http.StatusUnauthorized)
		res.requireError(t, api.CodeUnauthorized)
	})
}

// TestSetRoomBots 覆盖房主调整测试 Bot 数量的 HTTP 契约。
func TestSetRoomBots(t *testing.T) {
	env := newTestEnv(t, config.Config{})

	res := env.do(http.MethodPut, "/api/v1/rooms/r-1a2b/bots",
		reqOpts{token: env.player.Token, body: `{"count":2}`})
	res.requireStatus(t, http.StatusOK)
	call := env.rooms.lastBot(t)
	if call.roomID != "r-1a2b" || call.playerID != env.player.PlayerID || call.count != 2 {
		t.Fatalf("调用参数 = %+v，期望 room_id=r-1a2b / player_id=%s / count=2", call, env.player.PlayerID)
	}

	missing := env.do(http.MethodPut, "/api/v1/rooms/r-1a2b/bots",
		reqOpts{token: env.player.Token, body: `{}`})
	missing.requireStatus(t, http.StatusBadRequest)
	missing.requireError(t, api.CodeBadMessage)
}
