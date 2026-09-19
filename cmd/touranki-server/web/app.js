// touranki 调试客户端：在一个页面里替你开好若干名玩家（各自 token + WebSocket），
// 直接跑一局。只用于本地调试，不含任何规则判断——一切以服务端返回的状态为准。
//
// 协议要点（见 touranki-server README 5、6 节）：
// - HTTP：POST /api/v1/sessions 换 token；房间的创建 / 加入 / 准备 / 开局走 REST；
// - WebSocket：/api/v1/ws，首条消息 auth{token}；操作发 action{request_id, action}，
//   服务端推 room / state / events / response。

'use strict';

const S = {
  room: null,          // room 快照（服务端推的）
  players: [],         // [{name, token, id, ws, state, private, pending, online, error}]
  events: [],          // 合并后的事件日志（按到达顺序）
  eventIndex: new Map(),// 事件去重键 → 日志条目
  showAll: false,   // 默认关闭：只显示当前需要行动者的私有信息（热座玩法）；勾选后全知（调试）
  hint: '',         // 输入没填全时的提示（不发送请求）
  requestSeq: 1,
  roles: new Map(),    // player_id → 本地已知的身份卡（本人视角 / 公开状态）
  reconnect: new Map(),// playerIndex → 重连定时器
};

// ---------------------------------------------------------------- 小工具

const $ = (sel) => document.querySelector(sel);

function node(tag, attrs = {}, ...children) {
  const element = document.createElement(tag);
  for (const [key, value] of Object.entries(attrs)) {
    if (key === 'onclick') element.onclick = value;
    else if (key === 'class') element.className = value;
    else if (value !== undefined && value !== null) element.setAttribute(key, value);
  }
  for (const child of children.flat()) {
    if (child === null || child === undefined || child === false) continue;
    element.append(child instanceof Node ? child : document.createTextNode(String(child)));
  }
  return element;
}

function clear(element) {
  element.replaceChildren();
}

// roleName 把角色 id 变成「中文名（阵营）」，未知则原样返回。
function roleLabel(role) {
  if (!role) return '？';
  const camps = { jiki: '自机', boss: 'BOSS', yajiuma: '野次马' };
  return `${role.name || role.id}（${camps[role.camp] || role.camp}）`;
}

const PLACE_COMBO = {
  human_village: [{ label: '抽博丽卡', action: { type: 'area', place: 'human_village', deck: 'hakurei' } },
                  { label: '抽守矢卡', action: { type: 'area', place: 'human_village', deck: 'moriya' } }],
};

// ---------------------------------------------------------------- HTTP

async function api(method, path, { token, body } = {}) {
  const headers = {};
  if (token) headers['Authorization'] = `Bearer ${token}`;
  if (body !== undefined) headers['Content-Type'] = 'application/json';
  const response = await fetch(path, { method, headers, body: body === undefined ? undefined : JSON.stringify(body) });
  const payload = await response.json().catch(() => ({}));
  if (!response.ok || (payload.ok === false)) {
    const code = payload?.error?.code || payload?.error?.code === 0 ? payload.error.code : `HTTP_${response.status}`;
    const message = payload?.error?.message || payload?.message || path;
    throw new Error(`${code}: ${message}`);
  }
  return payload;
}

async function createSession(name) {
  const payload = await api('POST', '/api/v1/sessions', { body: { name } });
  const data = payload.data ?? payload;
  return { name, token: data.token, id: data.player_id };
}

// ---------------------------------------------------------------- 开局

async function setupGame() {
  const count = Number($('#setup-count').value);
  const mode = $('#setup-mode').value;
  const seedText = $('#setup-seed').value.trim();
  const status = $('#setup-status');
  const setStatus = (text) => { status.textContent = text; };

  try {
    $('#setup-start').disabled = true;
    S.room = null;
    S.players = [];
    S.events = [];
    S.eventIndex = new Map();
    S.roles = new Map();
    setStatus(`创建 ${count} 个会话…`);
    for (let i = 1; i <= count; i++) S.players.push(await createSession(`玩家${i}`));

    const ruleset = { mode, abilities: mode !== 'basic' };
    const body = { name: `调试局 ${new Date().toLocaleTimeString()}`, max_players: count, is_public: false, ruleset };
    if (seedText !== '') body.seed = Number(seedText);
    setStatus('创建房间…');
    const created = await api('POST', '/api/v1/rooms', { token: S.players[0].token, body });
    const roomID = (created.data ?? created).room_id;

    setStatus('其余玩家加入并准备…');
    for (const player of S.players.slice(1)) {
      await api('POST', `/api/v1/rooms/${roomID}/join`, { token: player.token });
    }
    for (const player of S.players) {
      await api('POST', `/api/v1/rooms/${roomID}/ready`, { token: player.token, body: { ready: true } });
    }
    setStatus('开局…');
    await api('POST', `/api/v1/rooms/${roomID}/start`, { token: S.players[0].token });

    $('#setup').hidden = true;
    $('#game').hidden = false;
    setStatus('');
    for (const player of S.players) connect(player);
  } catch (error) {
    setStatus(`失败：${error.message}`);
    $('#setup-start').disabled = false;
  }
}

// ---------------------------------------------------------------- WebSocket

function connect(player) {
  const scheme = location.protocol === 'https:' ? 'wss' : 'ws';
  const socket = new WebSocket(`${scheme}://${location.host}/api/v1/ws`);
  player.ws = socket;
  player.online = false;

  socket.onopen = () => socket.send(JSON.stringify({ type: 'auth', token: player.token }));
  socket.onmessage = (event) => handleMessage(player, JSON.parse(event.data));
  socket.onclose = () => {
    player.online = false;
    render();
    // 服务端允许重连：断了就退避重连（一位玩家同时只保留一条连接）。
    if (S.reconnect.has(player.name)) return;
    const timer = setTimeout(() => { S.reconnect.delete(player.name); connect(player); }, 1500);
    S.reconnect.set(player.name, timer);
  };
  player.pinger = player.pinger || setInterval(() => {
    if (socket.readyState === WebSocket.OPEN) socket.send(JSON.stringify({ type: 'ping', ts: Date.now() }));
  }, 30000);
}

function socket_send(player, message) {
  if (player.ws && player.ws.readyState === WebSocket.OPEN) player.ws.send(JSON.stringify(message));
}

function handleMessage(player, message) {
  switch (message.type) {
    case 'welcome':
      player.id = message.player_id;
      player.online = true;
      // 服务端只推增量事件；开局时的事件要靠一次 sync 补齐（since_seq=0 表示从头要）。
      socket_send(player, { type: 'sync', since_seq: 0 });
      break;
    case 'room':
      S.room = message.room;
      break;
    case 'state':
      player.state = message.state;
      player.private = message.private;
      player.pending = message.pending;
      if (player.id && message.private?.role_card) S.roles.set(player.id, message.private.role_card);
      break;
    case 'events':
      for (const event of message.events || []) {
        // 同一条事件会按「可见的人」逐连接推送（每个玩家一条连接）→ 这里按内容去重，
        // 只把可见者名单合并起来，日志才不会被同一件事刷满。
        const key = `${event.seq}|${event.type}|${JSON.stringify(event.data ?? {})}`;
        const existing = S.eventIndex.get(key);
        if (existing) {
          existing.seen.add(player.name);
          continue;
        }
        const entry = { ...event, seen: new Set([player.name]) };
        S.eventIndex.set(key, entry);
        S.events.push(entry);
      }
      break;
    case 'response':
      if (!message.ok) player.error = `${message.request_id}: ${message.error?.code} ${message.error?.message || ''}`;
      else player.error = null;
      break;
    case 'error':
      player.error = `${message.code}: ${message.message}`;
      break;
    default:
      return;
  }
  render();
}

// ---------------------------------------------------------------- 发送操作

function send(player, action) {
  if (!player || !player.ws || player.ws.readyState !== WebSocket.OPEN) return;
  player.error = null; // 清掉上一次的报错，避免和新结果混在一起
  const request_id = `c-${S.requestSeq++}`;
  player.ws.send(JSON.stringify({ type: 'action', request_id, action }));
}

function playerAction(action, promptID) {
  if (promptID) action.prompt_id = promptID;
  return action;
}

// ---------------------------------------------------------------- 渲染

function render() {
  const toggle = $('#toggle-all');
  if (toggle && toggle.checked !== S.showAll) toggle.checked = S.showAll;
  renderStatus();
  renderBoard();
  renderPlayers();
  renderActions();
  renderLog();
}

function stateOf() {
  // 公开状态：任取一名玩家的 state（公开字段对所有玩家一致）。
  for (const player of S.players) if (player.state) return player.state;
  return null;
}

function playerByID(id) {
  return S.players.find((player) => player.id === id) || null;
}

// actingPlayer 返回当前需要行动的人：有待回应询问的人，否则是回合玩家。
function actingPlayer() {
  const state = stateOf();
  return S.players.find((player) => player.pending) || playerByID(state?.turn?.player) || null;
}

// visibleTo 报告某玩家的私有信息此刻是否可见。
//
// 规则：勾了「全知视角」则全可见（调试）；否则只看得到当前需要行动的那个人 ——
// 热座玩法下键盘就在他手上，其他人只显示公开信息（HP 上限也属于私有信息，见 Core DESIGN 9）。
function visibleTo(playerID) {
  if (S.showAll) return true;
  const acting = actingPlayer();
  return !!acting && acting.id === playerID;
}

// hpText 显示「当前 HP / 上限」。
//
// 上限来源优先级：公开状态里的 hp（角色已公开时服务端会给）→ 本地已知的身份卡
// （本人视角；全知视角下所有人的都已知）→ 未知则显示 ?。
function hpText(state, playerID) {
  const row = (state?.players || []).find((item) => item.id === playerID);
  if (!row) return '?';
  let max = row.hp;
  if ((max === null || max === undefined) && visibleTo(playerID)) {
    const roleCard = playerByID(playerID)?.private?.role_card || S.roles.get(playerID);
    if (roleCard) max = roleCard.hp;
  }
  if (max === null || max === undefined) return `? - ${row.damage}`;
  return `${max - row.damage}/${max}`;
}

function renderStatus() {
  const box = $('#status');
  clear(box);
  if (!S.room) { box.append('等待房间…'); return; }
  const state = stateOf();
  const room = S.room;
  const turn = state?.turn || {};
  const turner = playerByID(turn.player);

  const parts = [
    node('strong', {}, room.name || room.room_id),
    node('span', { class: 'tag' }, `阶段 ${room.phase}`),
    state ? node('span', { class: 'tag' }, `轮次 ${state.round ?? 1}`) : null,
    state ? node('span', { class: 'tag' }, `步骤 ${turn.step || '-'}`) : null,
    node('span', { class: 'tag' }, `行动者 ${turner ? turner.name : (room.turn_player ? '（已离开）' : '-')}`),
  ];
  box.append(node('div', { class: 'row' }, parts));

  if (room.result) {
    box.append(node('p', { class: 'warn' },
      `服务端结算：${room.result.reason}（${room.result.cause}）→ ${playerByID(room.result.conceder)?.name || room.result.conceder} 认输`));
  }
  if (state?.result) {
    box.append(node('p', { class: 'win' }, `规则胜负：${JSON.stringify(state.result)}`));
  }
  if (room.turn_deadline) {
    const deadline = new Date(room.turn_deadline).getTime();
    box.append(node('span', { class: 'tag', id: 'deadline' }, '回合计时 …'));
    S.deadline = deadline;
  } else {
    S.deadline = null;
  }
}

function renderBoard() {
  const box = $('#board');
  clear(box);
  const state = stateOf();
  if (!state) return;
  for (const place of state.board?.places || []) {
    const occupants = (state.players || []).filter((player) => player.slot === place.slot);
    box.append(node('div', { class: 'place' },
      node('div', { class: 'place-name' }, `${place.name} `, node('span', { class: 'numbers' }, `[${place.numbers.join(',')}]`)),
      node('div', { class: 'place-slot' }, `slot ${place.slot}`),
      node('div', { class: 'occupants' }, occupants.map((player) =>
        node('span', { class: 'chip' }, `${playerByID(player.id)?.name || player.id} ${player.damage > 0 ? `-${player.damage}` : ''}`))),
    ));
  }
  box.append(node('div', { class: 'place raw' },
    node('div', { class: 'place-name' }, '卡组'),
    node('div', {}, Object.entries(state.decks || {}).map(([id, deck]) =>
      node('div', {}, `${id}: 剩 ${deck.remaining} / 弃 ${deck.discard}${deck.discard_visible ? '' : '（不可见）'}`))),
  ));
}

function renderPlayers() {
  const table = $('#players');
  clear(table);
  const state = stateOf();
  if (!state) return;
  // 谁需要行动（回合玩家或待回应者）→ 关闭全知视角时，只有这个人的私有信息可见。
  const acting = actingPlayer();
  const actingVisible = (playerID) => S.showAll || (acting && acting.id === playerID);
  table.append(node('tr', {}, ['座位', '玩家', '状态', '位置', 'HP', '身份', '装备', '私有信息'].map((head) => node('th', {}, head))));

  for (const [index, slot] of (state.players || []).entries()) {
    const player = S.players.find((item) => item.id === slot.id) || { name: slot.id };
    const privateInfo = player.private || {};
    const visible = actingVisible(slot.id);
    const roleCard = privateInfo.role_card;
    const place = (state.board?.places || []).find((item) => item.slot === slot.slot);
    const abilities = (privateInfo.abilities || []).map((ability) => node('span', {
      class: `chip ${ability.usable ? 'chip-ok' : ''}`,
      title: ability.usable ? '当前可用' : '当前不可用（时机或条件不满足）',
    }, `${ability.id}${ability.used ? '（已用）' : ability.usable ? '（可用）' : ''}`));
    const klein = (privateInfo.klein_memory || []).map((memory) =>
      node('div', {}, `${memory.direction === 'drawn' ? '抽到' : '收到'} ${memory.card_id || memory.card?.id}`));

    table.append(node('tr', { class: slot.id === state.turn?.player ? 'row-turn' : '' },
      node('td', {}, String(slot.seat ?? index)),
      node('td', {}, player.name, slot.alive ? '' : '（已死亡）'),
      node('td', {}, `${slot.id === state.turn?.player ? '行动中 ' : ''}${slot.revealed ? '已公开' : '未公开'}`),
      node('td', {}, place ? place.name : '（未落位）'),
      node('td', {}, hpText(state, slot.id)),
      node('td', {}, slot.role ? roleLabel(slot.role) : visible && roleCard ? roleLabel(roleCard) : '？'),
      node('td', {}, (slot.equipment || []).join('、') || '—'),
      node('td', {}, visible ? node('div', {}, abilities, klein) : '—'),
    ));
  }
}

function renderActions() {
  const box = $('#actions');
  clear(box);
  // 被拒的操作要显眼：错误只在日志里时，玩家会以为「按钮点了没反应」。
  for (const player of S.players) {
    if (player.error) box.append(node('div', { class: 'warn' }, `上一次操作被拒（${player.name}）：${player.error}`));
  }
  const state = stateOf();
  if (!state) { box.append('等待对局状态…'); return; }

  // 1) 谁的询问 → 谁来作答（可能与行动者不同，例如命莲寺卡交给别人）。
  const pendingPlayer = S.players.find((player) => player.pending);
  if (pendingPlayer) {
    const pending = pendingPlayer.pending;
    box.append(node('div', { class: 'callout' },
      node('strong', {}, `${pendingPlayer.name} 需要回应：`),
      ` ${pending.text || pending.kind}`));
    const buttons = (pending.options || []).map((option) => node('button', {
      onclick: () => send(pendingPlayer, { type: 'respond', prompt_id: pending.prompt_id, value: option.value }),
    }, option.label || JSON.stringify(option.value)));
    box.append(node('div', { class: 'row' }, buttons));
    if (pending.allow_pass) {
      box.append(node('button', {
        onclick: () => send(pendingPlayer, playerAction({ type: 'pass' }, pending.prompt_id)),
      }, '放弃（不执行）'));
    }
    return;
  }

  // 2) 无询问：轮到谁，谁出牌。
  const turner = playerByID(state.turn?.player);
  if (!turner) { box.append('等待其他玩家…'); return; }
  if (state.phase !== 'running') { box.append(`对局状态：${state.phase}`); return; }
  box.append(node('div', { class: 'callout' }, node('strong', {}, `轮到 ${turner.name}`), `（步骤 ${state.turn.step}）`));

  const step = state.turn.step;
  const controls = [];
  if (S.hint) controls.push(node('div', { class: 'warn' }, S.hint));

  if (step === 'move') {
    controls.push(node('button', { onclick: () => send(turner, { type: 'move', mode: 'dice' }) }, '掷骰移动'));
    const slots = (state.board?.places || []).map((place) =>
      node('option', { value: place.slot }, `${place.slot} ${place.name}`));
    controls.push(node('div', { class: 'row' },
      node('span', { class: 'hint' }, '相邻移动（需能力，可跨射程）：'),
      node('select', { id: 'adj-slot' }, node('option', { value: '' }, '（选择场所格）'), slots),
      node('button', {
        onclick: () => {
          const slot = document.getElementById('adj-slot')?.value || '';
          if (slot === '') { S.hint = '先选择相邻移动的目的地格'; render(); return; }
          S.hint = '';
          send(turner, { type: 'move', mode: 'adjacent', slot: Number(slot) });
        },
      }, '移动'),
    ));
  }

  if (step === 'area') {
    const row = (state.players || []).find((item) => item.id === turner.id);
    const place = (state.board?.places || []).find((item) => item.slot === row?.slot);
    const others = (state.players || []).filter((item) => item.id !== turner.id && item.alive)
      .map((item) => ({ value: item.id, label: playerByID(item.id)?.name || item.id }));
    const built = buildAreaControls(place, others, turner, state);
    controls.push(...built);
  }

  if (step === 'attack') {
    const targets = (state.players || []).filter((item) => item.id !== turner.id && item.alive)
      .map((item) => ({ id: item.id, label: playerByID(item.id)?.name || item.id }));
    const selected = new Set();
    const boxes = targets.map((target) => node('label', { class: 'chip' },
      node('input', { type: 'checkbox', onchange: (event) => { event.target.checked ? selected.add(target.id) : selected.delete(target.id); } }),
      ` ${target.label}`));
    controls.push(node('div', { class: 'row' }, boxes));
    controls.push(node('button', {
      onclick: () => {
        if (selected.size === 0) { S.hint = '先勾选至少一名目标再攻击（射程由服务端判定）'; render(); return; }
        S.hint = '';
        send(turner, { type: 'attack', targets: [...selected] });
      },
    }, '攻击选中目标'));
  }

  // 能力按钮与步骤无关：是否能用由引擎判定（时机不对会返回 ILLEGAL_ACTION 并显示在日志里）。
  for (const ability of turner.private?.abilities || []) {
    if (!ability.usable) continue;
    controls.push(node('button', {
      class: 'ability',
      onclick: () => send(turner, { type: 'ability', ability: ability.id }),
    }, `能力：${ability.id}`));
  }

  if (step !== '') {
    controls.push(node('button', { class: 'ghost', onclick: () => send(turner, { type: 'pass' }) }, '结束行动 / 过'));
    controls.push(node('button', { class: 'ghost', onclick: () => send(turner, { type: 'reveal' }) }, '公开身份（满足条件时可用）'));
  }

  box.append(node('div', { class: 'row' }, controls));
}

// requireTarget 取出下拉里选中的目标；没选就把提示写进 S.hint 并返回 null。
function requireTarget(id, what) {
  const value = document.getElementById(id)?.value || '';
  if (value === '') {
    S.hint = `先选择${what}`;
    render();
    return null;
  }
  S.hint = '';
  return value;
}

// buildAreaControls 按「所在场所」给出该场所能做哪些区域动作（参数的合法组合见 Core 引擎）。
function buildAreaControls(place, others, turner, state) {
  if (!place) return [node('span', { class: 'hint' }, '尚未落位：先移动')];
  const controls = [];
  if (S.hint) controls.push(node('div', { class: 'warn' }, S.hint));
  const targetSelect = (id) => node('select', { id },
    node('option', { value: '' }, '（选择目标）'),
    others.map((other) => node('option', { value: other.value }, other.label)));

  switch (place.place) {
    case 'hakurei':
      controls.push(node('button', { onclick: () => send(turner, { type: 'area', place: 'hakurei' }) }, '博丽神社：抽一张博丽卡'));
      break;
    case 'moriya':
      controls.push(node('button', { onclick: () => send(turner, { type: 'area', place: 'moriya' }) }, '守矢神社：抽一张守矢卡'));
      break;
    case 'human_village':
      for (const combo of PLACE_COMBO.human_village) {
        controls.push(node('button', { onclick: () => send(turner, combo.action) }, `人类村落：${combo.label}`));
      }
      controls.push(node('div', { class: 'row' },
        node('span', { class: 'hint' }, '人类村落：抽命莲寺卡并交给目标'),
        targetSelect('hv-target'),
        node('button', {
          onclick: () => {
            const target = requireTarget('hv-target', '一名目标');
            if (target) send(turner, { type: 'area', place: 'human_village', deck: 'kleinji', target });
          },
        }, '执行'),
      ));
      break;
    case 'kleinji':
      controls.push(node('div', { class: 'row' },
        node('span', { class: 'hint' }, '命莲寺：抽一张命莲寺卡并交给目标'),
        targetSelect('kj-target'),
        node('button', {
          onclick: () => {
            const target = requireTarget('kj-target', '一名目标');
            if (target) send(turner, { type: 'area', place: 'kleinji', target });
          },
        }, '执行'),
      ));
      break;
    case 'eientei':
      controls.push(node('div', { class: 'row' },
        node('span', { class: 'hint' }, '永远亭：'),
        targetSelect('ei-target'),
        node('button', {
          onclick: () => {
            const target = requireTarget('ei-target', '一名目标');
            if (target) send(turner, { type: 'area', place: 'eientei', target, mode: 'damage' });
          },
        }, '造成 2 点伤害'),
        node('button', {
          onclick: () => {
            const target = requireTarget('ei-target', '一名目标');
            if (target) send(turner, { type: 'area', place: 'eientei', target, mode: 'heal' });
          },
        }, '回复 1 点'),
      ));
      break;
    case 'magic_forest': {
      const equipment = [];
      for (const row of state.players || []) {
        for (const card of row.equipment || []) equipment.push({ owner: row.id, card });
      }
      const select = node('select', { id: 'mf-card' },
        node('option', { value: '' }, '（自动选择）'),
        equipment.map((item) => node('option', { value: item.card },
          `${item.card}（${playerByID(item.owner)?.name || item.owner}）`)));
      controls.push(node('div', { class: 'row' },
        node('span', { class: 'hint' }, '魔法之森：夺取一件装备'),
        select,
        node('button', {
          onclick: () => {
            const action = { type: 'area', place: 'magic_forest' };
            const card = $('#mf-card').value;
            if (card) action.card = card;
            send(turner, action);
          },
        }, '执行'),
      ));
      break;
    }
    default:
      controls.push(node('span', { class: 'hint' }, `场所 ${place.name}：无可用区域动作`));
  }
  return controls;
}

function renderLog() {
  const box = $('#log');
  clear(box);
  const errorLines = S.players.filter((player) => player.error)
    .map((player) => node('div', { class: 'log-error' }, `${player.name}：${player.error}`));
  box.append(...errorLines);
  for (const event of S.events.slice(-120).reverse()) {
    box.append(node('div', { class: `log-line log-${event.visibility || 'public'}` },
      node('span', { class: 'log-seq' }, `#${event.seq}`),
      node('span', { class: 'log-type' }, event.type),
      node('span', { class: 'log-data' }, JSON.stringify(event.data ?? {}).slice(0, 160)),
      event.visibility === 'private' && event.seen
        ? node('span', { class: 'log-to' }, `→ ${[...event.seen].join('、')}`)
        : null,
    ));
  }
}

// ---------------------------------------------------------------- 交互

$('#setup-start').addEventListener('click', setupGame);
$('#toggle-all').addEventListener('change', (event) => {
  S.showAll = event.target.checked;
  S.hint = '';
  render();
});

setInterval(() => {
  const element = $('#deadline');
  if (!element || !S.deadline) return;
  const seconds = Math.max(0, Math.round((S.deadline - Date.now()) / 1000));
  element.textContent = `回合计时 ${seconds}s`;
}, 250);
