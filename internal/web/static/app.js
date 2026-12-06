/* GuideFlow dashboard — vanilla JS, no build step. */
'use strict';

const KIND_COLORS = {
  audio: '#4da3ff', image: '#b58cff', subtitle: '#39d6d6',
  text: '#35d07f', push: '#ffb020',
};
const STREAM_PALETTE = ['#4da3ff', '#b58cff', '#39d6d6', '#35d07f', '#ffb020',
  '#ff5c7a', '#f78c6b', '#9ecbff', '#d0b8ff', '#8eeeee', '#ffe08a', '#ff9ecb'];

let snap = null;
let selectedConn = null;
let selectedStream = null;
let es = null;
let trace = [];
let searchText = '';
let drawQueued = false;

const $ = (id) => document.getElementById(id);

function fmtB(n) {
  n = Number(n) || 0;
  if (n < 1024) return n + ' B';
  if (n < 1024 * 1024) return (n / 1024).toFixed(1) + ' KB';
  return (n / (1024 * 1024)).toFixed(2) + ' MB';
}
function fmtKbps(bps) {
  if (bps >= 1e6) return (bps / 1e6).toFixed(1) + ' Mbps';
  return Math.round(bps / 1000) + ' kbps';
}
function streamColor(id) {
  if (id === 0) return '#8a97b5';
  return STREAM_PALETTE[(id - 1) % STREAM_PALETTE.length];
}
function esc(s) {
  return String(s == null ? '' : s).replace(/[&<>"]/g, (c) =>
    ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]));
}
function toast(msg, isErr) {
  let t = document.querySelector('.toast');
  if (!t) { t = document.createElement('div'); t.className = 'toast'; document.body.appendChild(t); }
  t.textContent = msg;
  t.className = 'toast show' + (isErr ? ' err' : '');
  clearTimeout(t._h);
  t._h = setTimeout(() => { t.className = 'toast'; }, 2600);
}

async function postControl(body) {
  try {
    const r = await fetch('/api/control', {
      method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body),
    });
    const j = await r.json();
    if (!j.ok) toast('操作失败: ' + (j.error || r.status), true);
    else toast('已下发: ' + body.action);
    refresh();
  } catch (e) { toast('请求失败: ' + e.message, true); }
}

async function refresh() {
  if (!selectedConn) return;
  try {
    const r = await fetch('/api/state?conn=' + encodeURIComponent(selectedConn));
    snap = await r.json();
    renderAll();
  } catch (_) {}
}

function connect() {
  if (es) { try { es.close(); } catch (_) {} es = null; }
  trace = [];
  if (!selectedConn) return;
  es = new EventSource('/api/events?conn=' + encodeURIComponent(selectedConn));
  es.addEventListener('snapshot', (e) => {
    try { snap = JSON.parse(e.data); } catch (_) { return; }
    if (!snap.connections.some((c) => c.id === selectedConn)) {
      selectedConn = snap.connections[0]?.id || null;
      selectedStream = null;
      connect();
      return;
    }
    if (snap.selected) {
      trace = snap.selected.frameTail.slice();
      if (selectedStream != null && !snap.selected.streams.some((s) => s.id === selectedStream)) {
        selectedStream = null;
      }
    }
    renderAll();
  });
  es.addEventListener('frame', (e) => {
    let ev; try { ev = JSON.parse(e.data); } catch (_) { return; }
    if (ev.connId !== selectedConn || ev.read) return; // wire-order trace uses tx events only
    trace.push(ev);
    if (trace.length > 320) trace.shift();
    scheduleDraw();
  });
  es.onopen = () => setSseDot(true);
  es.onerror = () => setSseDot(false);
}

function setSseDot(live) {
  const d = $('sseDot');
  d.className = 'dot ' + (live ? 'live' : 'dead');
  $('sseText').textContent = live ? '实时推送' : '重连中…';
}

/* ---------------- rendering ---------------- */

function preserveFocusRender(container, html) {
  const ae = document.activeElement;
  const focusId = ae && ae.id ? ae.id : null;
  let selStart = null, selEnd = null;
  if (ae && typeof ae.selectionStart === 'number') { selStart = ae.selectionStart; selEnd = ae.selectionEnd; }
  container.innerHTML = html;
  if (focusId) {
    const n = document.getElementById(focusId);
    if (n) {
      n.focus();
      if (selStart != null && n.setSelectionRange) { try { n.setSelectionRange(selStart, selEnd); } catch (_) {} }
    }
  }
}

function renderGlobal() {
  const c = snap.counters || {};
  $('stConns').textContent = snap.connections.length;
  const active = snap.connections.reduce((a, x) => a + x.active, 0);
  $('stActive').textContent = active;
  $('stDone').textContent = c.byteVerified || 0;
  $('stCancel').textContent = (c.cancelled || 0) + '/' + (c.replaced || 0);
  $('stPush').textContent = (c.pushAccepted || 0) + '/' + (c.pushRejected || 0);
  const idle = snap.connections.length
    ? snap.connections.reduce((a, x) => a + x.idleRatio * x.total, 0) / Math.max(1, snap.connections.reduce((a, x) => a + x.total, 0))
    : 0;
  $('stIdle').textContent = (idle * 100).toFixed(1) + '%';
  const ab = $('auditBadge');
  if (snap.audit && snap.audit.ok) { ab.textContent = '一致 ✓'; ab.className = 'badge ok'; }
  else { ab.textContent = '不一致 ' + (snap.audit?.mismatches ?? 0); ab.className = 'badge bad'; }
}

function renderConnList() {
  const q = searchText.trim().toLowerCase();
  const list = snap.connections.filter((c) => {
    if (!q) return true;
    return c.id.toLowerCase().includes(q) || c.deviceId.toLowerCase().includes(q) ||
      fmtKbps(c.rateBps).toLowerCase().includes(q);
  });
  $('connCount').textContent = snap.connections.length;
  const html = list.map((c) => {
    const sel = c.id === selectedConn ? ' sel' : '';
    const idlePct = Math.min(100, c.idleRatio * 100);
    return `<div class="conn-card${sel}" data-conn="${esc(c.id)}">
      <div class="conn-row1"><span class="conn-id">${esc(c.id)}</span><span class="conn-dev">${esc(c.deviceId)}</span></div>
      <div class="conn-prof">${fmtKbps(c.rateBps)} · 延迟 ${c.latencyMs.toFixed(0)}ms · 慢消费 ${fmtB(c.drainBps)}/s · 余量 ${fmtB(c.margin)}</div>
      <div class="conn-bar"><i style="width:${idlePct.toFixed(1)}%"></i></div>
      <div class="conn-meta">
        <span>活跃 ${c.active}/${c.total} · 完成 ${c.done} · 取消 ${c.cancelled} · 替代 ${c.replaced}</span>
        <span class="${c.negativeCredit > 0 ? 'neg-flag' : ''}">干等 ${idlePct.toFixed(1)}%${c.negativeCredit > 0 ? ' · 负额度×' + c.negativeCredit : ''}</span>
      </div>
    </div>`;
  }).join('');
  $('connList').innerHTML = html || '<p class="muted small" style="padding:12px">无匹配连接</p>';
}

function currentConn() { return snap.selected || snap.connections.find((c) => c.id === selectedConn) || null; }

function renderToolbar() {
  const c = currentConn();
  if (!c || !snap.selected) { $('toolbar').style.display = 'none'; return; }
  $('toolbar').style.display = '';
  $('tbConn').textContent = c.id;
  $('tbDevice').textContent = c.deviceId;
  $('tbProfile').textContent = `${fmtKbps(c.rateBps)} / ${c.latencyMs.toFixed(0)}ms / drain ${fmtB(c.drainBps)}/s`;

  const rateSel = $('linkRate');
  if (document.activeElement !== rateSel) {
    const opt = [...rateSel.options].find((o) => Math.abs(Number(o.value) - c.rateBps) < 1);
    rateSel.value = opt ? opt.value : String(Math.round(c.rateBps));
  }
  const latIn = $('linkLat');
  if (document.activeElement !== latIn) latIn.value = Math.round(c.latencyMs);
  const pol = $('pushPolicy');
  if (document.activeElement !== pol) pol.value = c.pushPolicy || 'missing-only';

  // window-notification overhead from the wire trace
  const tx = trace.filter((e) => !e.read);
  let winBytes = 0, totalWire = 0, winCount = 0;
  for (const e of tx) { totalWire += e.wire; if (e.typeName === 'WINDOW_SET') { winBytes += e.wire; winCount++; } }
  const oh = totalWire ? (winBytes / totalWire * 100) : 0;
  $('tbMetrics').innerHTML =
    `<span>方向字节 <b>c2s ${fmtB(c.c2sBytes)}</b> / <b>s2c ${fmtB(c.s2cBytes)}</b></span>` +
    `<span>线上帧 <b>${c.frames}</b></span>` +
    `<span>窗口通知 <b>${c.windowUpdates}</b> 次（本时间窗 WINDOW_SET ${winCount} 帧，占线上字节 <b>${oh.toFixed(2)}%</b>）</span>` +
    `<span>干等累计 <b>${c.starveMs}</b> ms · 占比 <b style="color:${c.idleRatio > 0.1 ? 'var(--warn)' : 'var(--ok)'}">${(c.idleRatio * 100).toFixed(1)}%</b></span>` +
    `<span>推送 <b>${c.pushAccepted}</b> 受 / <b>${c.pushRejected}</b> 拒</span>`;
}

function renderGroups() {
  const box = $('groupsBox');
  if (!box) return;
  const groups = (snap.selected && snap.selected.groups) || [];
  if (!groups.length) { box.innerHTML = ''; return; }
  const totalRefund = groups.reduce((a, g) => a + (g.refundedBytes || 0), 0);
  const shown = groups.slice(0, 10);
  const rows = shown.map((g) => {
    const refund = g.refundedBytes > 0
      ? `<span class="gr-refund" title="被替代/取消的旧组已发送并对账退还的接收余量">退还 ${fmtB(g.refundedBytes)}</span>`
      : '<span class="gr-refund zero">无退还</span>';
    return `<div class="group-row">
      <span class="gr-lang">${esc(g.lang)}</span>
      <span class="gr-name" title="${esc(g.group)}">${esc(g.group)}</span>
      <span class="gr-counts">活跃 <b>${g.active}</b> · 完成 ${g.done} · 取消 ${g.cancelled} · 替代 ${g.replaced}${g.failed ? ' · 失败 ' + g.failed : ''}</span>
      ${refund}
    </div>`;
  }).join('');
  const more = groups.length > shown.length ? `<div class="gr-more muted small">…另有 ${groups.length - shown.length} 个历史语言组（总计已退还 ${fmtB(totalRefund)}）</div>` : '';
  box.innerHTML = `<div class="groups-title">语言组 / 替代退款（共 ${groups.length} 组，累计退还 <b>${fmtB(totalRefund)}</b>）</div>${rows}${more}`;
}

function stateBadge(st) {
  return `<span class="state-badge state-${esc(st.state)}">${esc(st.state)}${st.clientState && st.clientState !== st.state ? ' / ' + esc(st.clientState) : ''}</span>`;
}

function renderStreams() {
  const c = snap.selected;
  const box = $('streamList');
  if (!c) { box.innerHTML = ''; return; }
  const streams = c.streams.slice().sort((a, b) => {
    const ta = ['active', 'new'].includes(a.state) ? 0 : 1;
    const tb = ['active', 'new'].includes(b.state) ? 0 : 1;
    if (ta !== tb) return ta - tb;
    return b.priority - a.priority || a.id - b.id;
  });
  const html = streams.map((s) => {
    const color = KIND_COLORS[s.kind] || streamColor(s.id);
    const pct = (s.progress * 100).toFixed(1);
    const stall = s.credit < 0;
    const done = s.state === 'done';
    const barCls = 'pbar' + (done ? ' done' : stall ? ' stall' : '');
    const creditCls = s.credit < 0 ? 'credit-neg' : 'credit-pos';
    const idlePct = (s.idleRatio * 100).toFixed(1);
    const depHtml = s.deps && s.deps.length
      ? `<span class="sc-deps">依赖 [${s.deps.join(', ')}]</span>` : '';
    const pushTag = s.push ? `<span class="kind-badge kind-push">PUSH</span>` : '';
    return `<div class="stream-card${selectedStream === s.id ? ' sel' : ''}" data-stream="${s.id}">
      <div class="sc-top">
        <span class="sc-dot" style="background:${color}"></span>
        <span class="sc-id">#${s.id}</span>
        <span class="kind-badge kind-${esc(s.kind)}">${esc(s.kind)}</span>
        ${pushTag}
        ${stateBadge(s)}
        <span class="sc-key" title="${esc(s.key)}">${esc(s.key)}</span>
        <span class="sc-group">${esc(s.group)}</span>
        ${depHtml}
      </div>
      <div class="sc-progress">
        <div class="${barCls}"><i style="width:${pct}%"></i></div>
        <span class="pct">${pct}%</span>
      </div>
      <div class="sc-ledger">
        <span>已发 <b>${fmtB(s.sent)}</b> / ${fmtB(s.size)} · 数据帧 ${s.dataFrames}</span>
        <span>窗口 M=<b>${fmtB(s.window)}</b> 已发 S=<b>${fmtB(s.sent)}</b></span>
        <span>还能发 C=M−S=<b class="${creditCls}">${s.credit >= 0 ? '+' : ''}${fmtB(s.credit)}</b>${stall ? ' ⛔停发等开窗' : ''}</span>
        <span>接收余量 B=<b>${fmtB(s.margin)}</b> · 已收 R=<b>${fmtB(s.received)}</b> · 已消费=<b>${fmtB(s.consumed)}</b> · 缓冲=${fmtB(s.buffered)}</span>
        <span>接收方空闲 M−R=<b>${fmtB(s.receiverFree)}</b> · 窗口通知 ${s.windowUpdates} 次</span>
        <span>首字节 <b>${s.firstByteMs ? s.firstByteMs.toFixed(0) + ' ms' : '–'}</b> · 总耗时 ${s.totalMs.toFixed(0)} ms</span>
      </div>
      <div class="sc-idle">干等占比
        <span class="idlebar"><i style="width:${Math.min(100, s.idleRatio * 100).toFixed(1)}%"></i></span>
        <b style="color:${s.idleRatio > 0.1 ? 'var(--warn)' : 'var(--ok)'}">${idlePct}%</b>
        <span>(${s.starveMs} ms 因无额度等待)</span>
      </div>
      <div class="sc-controls">
        <label>优先级 <input id="prio-${s.id}" type="number" min="0" max="255" value="${s.priority}"></label>
        <label>权重 <input id="weight-${s.id}" type="number" min="1" max="65535" value="${s.weight}"></label>
        <button class="btn small" data-act="prio" data-id="${s.id}">改优先级/权重</button>
        <label>接收余量 <input id="margin-${s.id}" class="margin-in" type="number" min="0" step="1024" value="${s.margin}"></label>
        <button class="btn small" data-act="margin" data-id="${s.id}">新旧差值补正</button>
        <button class="btn small" data-act="headers" data-id="${s.id}">头部顺序</button>
        <button class="btn small danger" data-act="cancel" data-id="${s.id}">取消请求</button>
      </div>
    </div>`;
  }).join('');
  preserveFocusRender(box, html || '<p class="muted small" style="padding:12px">该连接暂无请求</p>');
}

function renderHeaderCard() {
  const body = $('headerBody');
  if (selectedStream == null || !snap.selected) {
    body.innerHTML = '<p class="muted small">选择一个请求卡片后，这里按到达顺序展示 HINT 临时提示头、正式 HEADERS 与 TRAILER 尾部字段（含校验结果）。</p>';
    return;
  }
  const s = snap.selected.streams.find((x) => x.id === selectedStream);
  if (!s) { body.innerHTML = '<p class="muted small">流不存在</p>'; return; }
  const evs = s.headerEvents || [];
  if (!evs.length) {
    body.innerHTML = `<p class="muted small">流 #${s.id}（${esc(s.key)}）暂无头部事件（可能还在建立中）。</p>`;
    return;
  }
  const phaseLabel = { hint: 'HINT 临时提示头', headers: 'HEADERS 正式响应头', trailer: 'TRAILER 尾部字段' };
  body.innerHTML = `<div class="muted small" style="margin-bottom:6px">流 #${s.id} · ${esc(s.key)} · 客户端上层按此顺序收到 ${evs.length} 组元数据</div>` +
    evs.map((ev, i) => {
      const rows = (ev.fields || []).map((f) => `<tr><td class="k">${esc(f.K)}</td><td>${esc(f.V)}</td></tr>`).join('');
      return `<div class="hevent ${ev.phase}">
        <div class="hphase">${i + 1}. ${phaseLabel[ev.phase] || ev.phase} <span class="muted">(${ev.fields?.length || 0} fields)</span></div>
        <table>${rows}</table></div>`;
    }).join('');
}

function renderAudit() {
  const a = snap.audit || {};
  const lines = (a.checks || []).slice(0, 24).map((c) =>
    `<div class="audit-line ${c.ok ? 'ok' : 'bad'}"><span class="mk">${c.ok ? '✓' : '✗'}</span>
      <div><b>${esc(c.name)}</b>${c.detail ? `<div class="det">${esc(c.detail)}</div>` : ''}</div></div>`).join('');
  $('auditBody').innerHTML =
    `<div class="audit-summary">结论：<b style="color:${a.ok ? 'var(--ok)' : 'var(--bad)'}">${a.ok ? '全部一致' : a.mismatches + ' 处不一致'}</b> · 采样 t=${(a.atMs / 1000).toFixed(1)}s</div>` +
    (lines || '<p class="muted small">等待首次审计…</p>');
}

/* ---------------- canvas timeline ---------------- */

function scheduleDraw() {
  if (drawQueued) return;
  drawQueued = true;
  requestAnimationFrame(() => { drawQueued = false; drawTimeline(); renderFrameTable(); });
}

function renderLegend() {
  const c = snap.selected;
  if (!c) { $('legend').innerHTML = ''; return; }
  const ids = [...new Set(trace.filter((e) => !e.read).map((e) => e.streamId))].sort((a, b) => a - b);
  $('legend').innerHTML = ids.map((id) =>
    `<span><i style="background:${streamColor(id)}"></i>${id === 0 ? '连接控制' : '流#' + id}</span>`).join('') +
    `<span><i style="background:transparent;border:1.5px solid #8fc4ff"></i>C→S 控制帧</span>` +
    `<span><i style="background:#4da3ff"></i>S→C 数据帧</span>`;
}

function drawTimeline() {
  const canvas = $('timeline');
  const wrap = canvas.parentElement;
  const dpr = window.devicePixelRatio || 1;
  const W = Math.max(320, wrap.clientWidth - 20);
  const padL = 58, padR = 14, top = 10, bottom = 24, laneH = 22;
  const evs = trace.filter((e) => !e.read);
  const laneIds = [...new Set(evs.map((e) => e.streamId))].sort((a, b) => a - b);
  if (!laneIds.includes(0)) laneIds.unshift(0);
  const laneOf = new Map(laneIds.map((id, i) => [id, i]));
  const H = top + laneIds.length * laneH + bottom;
  canvas.style.height = H + 'px';
  canvas.width = Math.round(W * dpr);
  canvas.height = Math.round(H * dpr);
  const ctx = canvas.getContext('2d');
  ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
  ctx.clearRect(0, 0, W, H);

  const WIN = 12;
  const tMax = evs.length ? Math.max(...evs.map((e) => e.t)) : (snap ? snap.t : 0);
  const tMin = tMax - WIN;
  const plotW = W - padL - padR;
  const pxPerSec = plotW / WIN;
  const xOf = (t) => padL + (t - tMin) * pxPerSec;

  // time grid
  ctx.font = '10px ui-monospace, monospace';
  ctx.textBaseline = 'top';
  for (let t = Math.ceil(tMin / 2) * 2; t <= tMax; t += 2) {
    const x = xOf(t);
    ctx.strokeStyle = 'rgba(35,44,66,.7)';
    ctx.beginPath(); ctx.moveTo(x, top); ctx.lineTo(x, H - bottom); ctx.stroke();
    ctx.fillStyle = '#6f7da3';
    ctx.fillText(t.toFixed(0) + 's', x + 2, H - bottom + 6);
  }
  // lanes
  laneIds.forEach((id, i) => {
    const y = top + i * laneH;
    ctx.fillStyle = i % 2 ? 'rgba(255,255,255,.018)' : 'rgba(255,255,255,.005)';
    ctx.fillRect(0, y, W, laneH);
    ctx.strokeStyle = 'rgba(35,44,66,.5)';
    ctx.beginPath(); ctx.moveTo(0, y + laneH); ctx.lineTo(W, y + laneH); ctx.stroke();
    ctx.fillStyle = streamColor(id);
    ctx.fillRect(6, y + 6, 8, 8);
    ctx.fillStyle = '#8a97b5';
    ctx.fillText(id === 0 ? 'ctrl' : '#' + id, 18, y + 6);
  });

  // frames
  for (const ev of evs) {
    if (ev.t < tMin || ev.t > tMax + 0.5) continue;
    const lane = laneOf.get(ev.streamId) ?? 0;
    const y = top + lane * laneH + 4;
    const h = laneH - 8;
    const x = xOf(ev.t);
    let w = Math.max(2.5, (ev.wireMs / 1000) * pxPerSec);
    if (ev.type !== 'DATA') w = Math.max(3, Math.min(w, 14));
    if (x + w > W - padR) w = Math.max(2, W - padR - x);
    const color = streamColor(ev.streamId);
    const c2s = ev.dir === 'c2s';
    if (c2s) {
      ctx.strokeStyle = color;
      ctx.globalAlpha = 0.9;
      ctx.lineWidth = 1.2;
      ctx.strokeRect(x, y, w, h);
      ctx.globalAlpha = 0.25;
      ctx.fillStyle = color;
      ctx.fillRect(x, y, w, h);
      ctx.globalAlpha = 1;
    } else {
      ctx.fillStyle = color;
      ctx.globalAlpha = ev.type === 'DATA' ? 0.85 : 0.95;
      const r = Math.min(2.5, h / 2);
      roundRect(ctx, x, y, w, h, r);
      ctx.fill();
      ctx.globalAlpha = 1;
    }
  }
  // now marker
  const nx = xOf(tMax);
  if (nx >= padL && nx <= W - padR) {
    ctx.strokeStyle = 'rgba(255,255,255,.35)';
    ctx.setLineDash([3, 3]);
    ctx.beginPath(); ctx.moveTo(nx, top); ctx.lineTo(nx, H - bottom); ctx.stroke();
    ctx.setLineDash([]);
  }
}

function roundRect(ctx, x, y, w, h, r) {
  r = Math.min(r, w / 2, h / 2);
  ctx.beginPath();
  ctx.moveTo(x + r, y);
  ctx.arcTo(x + w, y, x + w, y + h, r);
  ctx.arcTo(x + w, y + h, x, y + h, r);
  ctx.arcTo(x, y + h, x, y, r);
  ctx.arcTo(x, y, x + w, y, r);
  ctx.closePath();
}

function renderFrameTable() {
  const body = $('frameBody');
  const rows = trace.filter((e) => !e.read).slice(-80).reverse();
  body.innerHTML = rows.map((e) => `<tr>
    <td>${e.t.toFixed(3)}</td>
    <td class="${e.dir === 'c2s' ? 'dir-c2s' : 'dir-s2c'}">${e.dir === 'c2s' ? '→ C→S' : '← S→C'}</td>
    <td class="ftype-${e.typeName}">${e.typeName}</td>
    <td>#${e.streamId}</td>
    <td>${e.payload}</td>
    <td>${e.wire}</td>
    <td>${e.wireMs.toFixed(1)}</td>
  </tr>`).join('');
}

function renderAll() {
  renderGlobal();
  renderConnList();
  renderToolbar();
  renderGroups();
  renderStreams();
  renderHeaderCard();
  renderAudit();
  renderLegend();
  drawTimeline();
  renderFrameTable();
}

/* ---------------- interactions ---------------- */

function selectConn(id) {
  if (id === selectedConn) return;
  selectedConn = id;
  selectedStream = null;
  connect();
  refresh();
  renderAll();
}

document.addEventListener('click', async (e) => {
  const card = e.target.closest('[data-conn]');
  if (card && !e.target.closest('.stream-card')) { selectConn(card.dataset.conn); return; }

  const actBtn = e.target.closest('[data-act]');
  if (actBtn) {
    const id = Number(actBtn.dataset.id);
    const act = actBtn.dataset.act;
    if (act === 'cancel') {
      postControl({ action: 'cancel', connId: selectedConn, streamId: id });
    } else if (act === 'margin') {
      const v = Number($('margin-' + id)?.value || 0);
      postControl({ action: 'setMargin', connId: selectedConn, streamId: id, margin: v });
    } else if (act === 'prio') {
      const p = Number($('prio-' + id)?.value || 128);
      const w = Number($('weight-' + id)?.value || 1);
      postControl({ action: 'setPriority', connId: selectedConn, streamId: id, priority: Math.max(0, Math.min(255, p)), weight: Math.max(1, Math.min(65535, w)) });
    } else if (act === 'headers') {
      selectedStream = id;
      renderStreams();
      renderHeaderCard();
      $('headerBody').scrollIntoView({ behavior: 'smooth', block: 'nearest' });
    }
    return;
  }

  if (e.target.id === 'applyLink') {
    postControl({
      action: 'setLink', connId: selectedConn,
      rateBps: Number($('linkRate').value), latencyMs: Number($('linkLat').value || 0),
    });
  } else if (e.target.id === 'doSwitch') {
    postControl({ action: 'replace', connId: selectedConn, lang: $('switchLang').value });
  } else if (e.target.id === 'doPush') {
    const c = snap?.selected;
    if (!c) return;
    let id = selectedStream && c.streams.find((s) => s.id === selectedStream && s.kind === 'audio' && ['active', 'new'].includes(s.state))
      ? selectedStream : null;
    if (id == null) {
      const a = c.streams.find((s) => s.kind === 'audio' && ['active', 'new'].includes(s.state));
      id = a ? a.id : null;
    }
    if (id == null) { toast('当前连接没有进行中的音频请求可预测推送', true); return; }
    postControl({ action: 'push', connId: selectedConn, streamId: id });
  } else if (e.target.id === 'runCases') {
    const btn = e.target;
    btn.disabled = true; btn.textContent = '用例运行中（约 10–20 秒）…';
    $('casesResult').innerHTML = '<p class="muted small">正在建立隔离链路并执行 7 项用例…</p>';
    try {
      const r = await fetch('/api/cases', { method: 'POST' });
      const j = await r.json();
      $('casesResult').innerHTML = (j.cases || []).map((c) =>
        `<div class="case-line"><span class="cn" style="color:${c.ok ? 'var(--ok)' : 'var(--bad)'}">[${c.ok ? 'PASS' : 'FAIL'}]</span> ${esc(c.name)}
         <div class="cd">${esc(c.detail)}</div></div>`).join('') +
        `<div class="case-line"><b>总判定：${j.pass ? '全部通过' : '存在失败'}</b></div>`;
    } catch (err) {
      $('casesResult').innerHTML = '<p class="muted small">运行失败: ' + esc(err.message) + '</p>';
    } finally {
      btn.disabled = false; btn.textContent = '在本进程运行隔离用例';
    }
  }
});

$('connSearch').addEventListener('input', (e) => { searchText = e.target.value; renderConnList(); });
$('pushPolicy').addEventListener('change', (e) => {
  postControl({ action: 'pushPolicy', connId: selectedConn, policy: e.target.value });
});
window.addEventListener('resize', scheduleDraw);

/* boot */
(async function boot() {
  try {
    const r = await fetch('/api/state');
    snap = await r.json();
    const q = new URLSearchParams(location.search).get('conn');
    selectedConn = (q && snap.connections.some((c) => c.id === q))
      ? q
      : (snap.connections[0]?.id || null);
    renderAll();
    connect();
  } catch (e) {
    $('connList').innerHTML = '<p class="muted small" style="padding:12px">无法连接后端: ' + esc(e.message) + '</p>';
  }
})();
