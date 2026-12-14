// Checkout operations dashboard. No dependencies: DOM + inline SVG.
// Every string that comes from the API (emails, error messages, ids) is
// inserted with textContent / text nodes, never innerHTML.

const REFRESH_MS = 2000;
const SVG_NS = 'http://www.w3.org/2000/svg';

const JOB_LABELS = {
  reserve_stock: 'Reserve stock',
  take_payment: 'Take payment',
  send_confirmation_email: 'Confirmation email',
  notify_warehouse: 'Notify warehouse',
  sync_billing: 'Sync billing',
  send_payment_declined_email: 'Declined-card email',
  refund_payment: 'Refund payment',
};
// Job states. Done/dead are good/bad (status colors); in-progress states use an ordinal blue ramp.
// Key order = segment order in the status bars: green and red are never adjacent
// (they collapse under red-green colour blindness).
// Cancelled: the job of a cancelled order that had nothing left to do.
const JOB_STATES = {
  done: { label: 'Done', color: 'var(--good)', icon: 'check' },
  running: { label: 'Running', color: 'var(--running)', icon: 'clock' },
  pending: { label: 'Pending', color: 'var(--pending)', icon: 'hollow' },
  cancelled: { label: 'Cancelled', color: 'var(--cancelled)', icon: 'dash' },
  dead: { label: 'Dead', color: 'var(--critical)', icon: 'alert' },
};
// An order's dots can also show its payment declined.
const DOT_STATES = {
  ...JOB_STATES,
  declined: { label: 'Declined', color: 'var(--warning)', icon: 'alert', darkGlyph: true },
};
// Attempt outcomes are status: they mean good / needs watching / bad.
const OUTCOMES = {
  succeeded: { label: 'Succeeded', color: 'var(--good)', icon: 'check' },
  retry: { label: 'Failed, will retry', short: 'Retrying', color: 'var(--warning)', icon: 'retry', darkGlyph: true },
  dead: { label: 'Failed, dead', short: 'Dead', color: 'var(--critical)', icon: 'alert' },
};
// pgbaton's scheduled-job run statuses.
const RUN_STATUSES = {
  succeeded: { label: 'Succeeded', color: 'var(--good)', icon: 'check' },
  skipped: { label: 'Skipped', color: 'var(--pending)', icon: 'hollow' },
  running: { label: 'Running', color: 'var(--running)', icon: 'clock' },
  warning: { label: 'Warning', color: 'var(--warning)', icon: 'alert', darkGlyph: true },
  failed: { label: 'Failed', color: 'var(--critical)', icon: 'alert' },
};
const ORDER_STATUSES = {
  processing: { label: 'In progress', color: 'var(--running)', icon: 'clock' },
  completed: { label: 'Completed', color: 'var(--good)', icon: 'check' },
  needs_attention: { label: 'Needs attention', color: 'var(--critical)', icon: 'alert' },
  cancelled: { label: 'Cancelled', color: 'var(--cancelled)', icon: 'dash' },
};
const CANCEL_REASONS = {
  payment_declined: 'Payment declined',
  cancelled_by_operator: 'Cancelled by operator',
};

const $ = (sel) => document.querySelector(sel);
const state = {
  window: localStorage.getItem('dashboard.window') ?? '15m',
  paused: false,
  token: sessionStorage.getItem('dashboard.token') ?? '',
  data: null,
  inflight: false,
  timelineIndex: null,
};

// ---------- DOM helpers ----------

function el(tag, attrs = {}, ...children) {
  const node = document.createElement(tag);
  for (const [k, v] of Object.entries(attrs)) {
    if (v === null || v === undefined || v === false) continue;
    if (k === 'class') node.className = v;
    else if (k.startsWith('on')) node.addEventListener(k.slice(2), v);
    else node.setAttribute(k, v === true ? '' : v);
  }
  append(node, children);
  return node;
}
function append(node, children) {
  for (const c of children.flat(Infinity)) {
    if (c === null || c === undefined || c === false) continue;
    node.append(c instanceof Node ? c : document.createTextNode(String(c)));
  }
  return node;
}
function svgEl(tag, attrs = {}, style = {}) {
  const node = document.createElementNS(SVG_NS, tag);
  for (const [k, v] of Object.entries(attrs)) node.setAttribute(k, v);
  Object.assign(node.style, style);
  return node;
}

/** A 16px status icon: filled circle in the status color with a glyph, so meaning never rides on color alone. */
function icon(kind, color, { darkGlyph = false } = {}) {
  const s = svgEl('svg', { viewBox: '0 0 16 16', class: 'icon', 'aria-hidden': 'true' });
  const glyph = darkGlyph ? '#0b0b0b' : '#ffffff';
  if (kind === 'hollow') {
    s.append(svgEl('circle', { cx: 8, cy: 8, r: 6, fill: 'none', 'stroke-width': 2 }, { stroke: color }));
    return s;
  }
  s.append(svgEl('circle', { cx: 8, cy: 8, r: 7.5 }, { fill: color }));
  const stroke = { fill: 'none', stroke: glyph, 'stroke-width': 1.8, 'stroke-linecap': 'round', 'stroke-linejoin': 'round' };
  const paths = {
    check: ['M4.6 8.3l2.2 2.2 4.6-4.8'],
    alert: ['M8 4.4v4.4', 'M8 11.4v0.2'],
    clock: ['M8 4.6V8l2.3 1.5'],
    retry: ['M11.2 8.6a3.3 3.3 0 1 1-1-3.2', 'M10.6 3.6v2.1H8.5'],
    dash: ['M5 8h6'],
  }[kind] ?? [];
  for (const d of paths) s.append(svgEl('path', { d, ...stroke }));
  return s;
}
function statusLabel(def, text = def.label) {
  return el('span', { class: 'status' }, icon(def.icon, def.color, def), el('span', {}, text));
}

// ---------- formatting ----------

const nf = new Intl.NumberFormat('en-US');
const fmtInt = (n) => (n === null || n === undefined ? '—' : nf.format(n));
const fmtCompact = (n) => new Intl.NumberFormat('en-US', { notation: n >= 10_000 ? 'compact' : 'standard', maximumFractionDigits: 1 }).format(n);
const fmtMoney = (cents, currency = 'USD') =>
  new Intl.NumberFormat('en-US', { style: 'currency', currency, maximumFractionDigits: cents >= 1_000_000 ? 0 : 2 }).format(cents / 100);
const fmtPct = (r) => (r === null || r === undefined ? '—' : `${(r * 100).toFixed(r > 0 && r < 0.1 ? 1 : 0)}%`);
function fmtDuration(ms) {
  if (ms === null || ms === undefined) return '—';
  if (ms < 1000) return `${Math.round(ms)} ms`;
  if (ms < 60_000) return `${(ms / 1000).toFixed(ms < 10_000 ? 1 : 0)} s`;
  if (ms < 3_600_000) return `${Math.floor(ms / 60_000)} min ${Math.round((ms % 60_000) / 1000)} s`;
  return `${(ms / 3_600_000).toFixed(1)} h`;
}
function fmtAgo(iso, now) {
  const s = Math.max(0, Math.round((now - Date.parse(iso)) / 1000));
  if (s < 5) return 'just now';
  if (s < 60) return `${s} s ago`;
  if (s < 3600) return `${Math.floor(s / 60)} min ago`;
  if (s < 86_400) return `${Math.floor(s / 3600)} h ago`;
  return `${Math.floor(s / 86_400)} d ago`;
}
function fmtIn(iso, now) {
  const s = Math.round((Date.parse(iso) - now) / 1000);
  if (s <= 5) return 'due now';
  if (s < 60) return `in ${s} s`;
  if (s < 3600) return `in ${Math.round(s / 60)} min`;
  if (s < 86_400) return `in ${Math.round(s / 3600)} h`;
  return `in ${Math.round(s / 86_400)} d`;
}
const fmtClock = (d, withSeconds) =>
  new Date(d).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', ...(withSeconds && { second: '2-digit' }) });

// ---------- tooltip ----------

const tooltip = () => $('#tooltip');
function showTooltip(head, rows, x, y) {
  const tt = tooltip();
  tt.replaceChildren(
    el('div', { class: 'tt-head' }, head),
    ...rows.map((r) => {
      const key = el('span', { class: 'line-key' });
      key.style.background = r.color;
      return el('div', { class: 'tt-row' }, key, el('strong', {}, r.value), el('span', {}, r.label));
    }),
  );
  tt.hidden = false;
  const { innerWidth: vw, innerHeight: vh } = window;
  const rect = tt.getBoundingClientRect();
  let left = x + 14;
  let top = y + 14;
  if (left + rect.width > vw - 8) left = x - rect.width - 14;
  if (top + rect.height > vh - 8) top = y - rect.height - 14;
  tt.style.left = `${Math.max(8, left)}px`;
  tt.style.top = `${Math.max(8, top)}px`;
}
const hideTooltip = () => (tooltip().hidden = true);

// ---------- sections ----------

function renderKpis(d) {
  const now = Date.parse(d.generatedAt);
  const dead = d.deadJobsTotal;
  $('#hero').replaceChildren(
    el('div', { class: 'label' }, 'Dead jobs (all time)'),
    el('div', { class: 'value' }, fmtInt(dead)),
    dead === 0
      ? statusLabel({ ...JOB_STATES.done }, 'Nothing needs attention')
      : statusLabel(ORDER_STATUSES.needs_attention, `${fmtInt(d.orders.needsAttentionAllTime)} ${d.orders.needsAttentionAllTime === 1 ? 'order needs' : 'orders need'} attention`),
  );

  const b = d.backlog;
  const a = d.attempts;
  const activeWorkers = d.workers.filter((w) => w.lastSeen && now - Date.parse(w.lastSeen) < 30_000).length;
  const lagWarn = b.oldestReadyWaitMs !== null && b.oldestReadyWaitMs > 30_000;
  const tiles = [
    {
      label: 'Orders placed',
      value: fmtCompact(d.orders.placed),
      note: `${fmtMoney(d.orders.revenueCents)} paid · ${fmtInt(d.orders.byStatus.cancelled)} cancelled`,
    },
    {
      label: 'Orders completed',
      value: fmtCompact(d.orders.byStatus.completed),
      note: d.orders.timeToCompleteMs.p50 === null ? 'No completed orders yet' : `p50 ${fmtDuration(d.orders.timeToCompleteMs.p50)} checkout → done`,
    },
    {
      label: 'Backlog now',
      value: fmtCompact(b.ready + b.running),
      note: `${fmtInt(b.ready)} ready · ${fmtInt(b.running)} running · ${fmtInt(b.scheduledRetry)} awaiting retry`,
    },
    {
      label: 'Oldest ready job',
      value: b.oldestReadyWaitMs === null ? '—' : fmtDuration(b.oldestReadyWaitMs),
      note: lagWarn ? statusLabel({ label: 'Workers falling behind', color: 'var(--warning)', icon: 'alert', darkGlyph: true }) : 'Time waiting for a worker',
    },
    {
      label: 'Attempt failure rate',
      value: fmtPct(a.failureRate),
      note: a.total ? `${fmtInt(a.totals.retry)} retried · ${fmtInt(a.totals.dead)} dead of ${fmtInt(a.total)}` : 'No attempts in window',
    },
    {
      label: 'Active workers',
      value: fmtInt(activeWorkers),
      note: b.staleLeases
        ? statusLabel({ label: '', color: 'var(--warning)', icon: 'alert', darkGlyph: true }, `${b.staleLeases} expired lease${b.staleLeases === 1 ? '' : 's'}`)
        : 'Heartbeat in the last 30 s',
    },
  ];
  $('#tiles').replaceChildren(
    ...tiles.map((t) => el('div', { class: 'tile' }, el('div', { class: 'label' }, t.label), el('div', { class: 'value' }, t.value), el('div', { class: 'note' }, t.note))),
  );
}

function legendItems(defs) {
  return defs.map((def) => {
    const sw = el('span', { class: 'swatch' });
    sw.style.background = def.color;
    return el('li', {}, sw, def.label);
  });
}

function niceTicks(max, count = 4) {
  if (max <= 0) return [0, 1];
  const raw = max / count;
  const mag = 10 ** Math.floor(Math.log10(raw));
  const step = [1, 2, 2.5, 5, 10].map((m) => m * mag).find((s) => s >= raw && (s >= 1 || mag < 1)) ?? 10 * mag;
  const s = Math.max(1, step);
  const ticks = [];
  for (let v = 0; v < max + s; v += s) ticks.push(Math.round(v));
  return ticks;
}

/** Rect with only the top corners rounded (data end), square at the baseline side. */
function topRoundedRect(x, y, w, h, r) {
  r = Math.max(0, Math.min(r, w / 2, h));
  return `M${x},${y + h}V${y + r}Q${x},${y} ${x + r},${y}H${x + w - r}Q${x + w},${y} ${x + w},${y + r}V${y + h}Z`;
}

function renderAttempts(d) {
  const { buckets, total } = d.attempts;
  const bucketLabel = fmtDuration(d.window.bucketMs).replace(' 0 s', '');
  $('#attempts-sub').textContent = `${fmtInt(total)} attempts finished · one column per ${bucketLabel}`;
  $('#attempts-legend').replaceChildren(...legendItems(Object.values(OUTCOMES)));

  const host = $('#attempts-plot');
  const W = Math.max(320, host.clientWidth || 800);
  const H = 230;
  const m = { t: 10, r: 8, b: 26, l: 40 };
  const pw = W - m.l - m.r;
  const ph = H - m.t - m.b;
  const n = buckets.length;
  const slot = pw / n;
  const bw = Math.max(2, Math.min(24, slot - 4));
  const maxTotal = Math.max(...buckets.map((b) => b.succeeded + b.retry + b.dead));
  const ticks = niceTicks(Math.max(maxTotal, 4));
  const top = ticks[ticks.length - 1];
  const y = (v) => m.t + ph - (v / top) * ph;

  const s = svgEl('svg', { viewBox: `0 0 ${W} ${H}`, height: H, role: 'img', tabindex: '0' });
  s.setAttribute(
    'aria-label',
    `Job attempts per ${bucketLabel}: ${d.attempts.totals.succeeded} succeeded, ${d.attempts.totals.retry} failed and will retry, ${d.attempts.totals.dead} failed permanently. Use the arrow keys to read each column, or open the table view.`,
  );

  for (const t of ticks) {
    s.append(svgEl('line', { x1: m.l, x2: W - m.r, y1: y(t), y2: y(t), 'stroke-width': 1 }, { stroke: t === 0 ? 'var(--axis)' : 'var(--grid)' }));
    const label = svgEl('text', { x: m.l - 8, y: y(t) + 4, 'text-anchor': 'end', class: 'axis-label' });
    label.textContent = fmtCompact(t);
    s.append(label);
  }

  const labelEvery = Math.ceil(n / Math.max(2, Math.floor(pw / 80)));
  const withSeconds = d.window.bucketMs < 60_000;
  buckets.forEach((b, i) => {
    const x = m.l + i * slot + (slot - bw) / 2;
    // Stack in pixels: every non-zero segment stays visible (min 3px) so a couple
    // of dead attempts never vanish under a tall green column; 2px surface gap between segments.
    let yCursor = y(0);
    const segs = ['succeeded', 'retry', 'dead'].filter((k) => b[k] > 0);
    segs.forEach((k, j) => {
      if (j > 0) yCursor -= 2;
      const h = Math.max(3, (b[k] / top) * ph - (j > 0 ? 2 : 0));
      const yTop = yCursor - h;
      const isTop = j === segs.length - 1;
      s.append(svgEl('path', { d: isTop ? topRoundedRect(x, yTop, bw, h, 4) : `M${x},${yTop}h${bw}v${h}h${-bw}Z` }, { fill: OUTCOMES[k].color }));
      yCursor = yTop;
    });
    if (i % labelEvery === 0) {
      const label = svgEl('text', { x: m.l + i * slot + slot / 2, y: H - 6, 'text-anchor': 'middle', class: 'axis-label' });
      label.textContent = fmtClock(b.start, withSeconds);
      s.append(label);
    }
  });

  const crosshair = svgEl('line', { y1: m.t, y2: m.t + ph, 'stroke-width': 1, visibility: 'hidden' }, { stroke: 'var(--text-secondary)' });
  s.append(crosshair);
  const hit = svgEl('rect', { x: m.l, y: m.t, width: pw, height: ph, fill: 'transparent' });
  s.append(hit);

  const show = (i, clientX, clientY) => {
    state.timelineIndex = i;
    const b = buckets[i];
    const cx = m.l + i * slot + slot / 2;
    crosshair.setAttribute('x1', cx);
    crosshair.setAttribute('x2', cx);
    crosshair.setAttribute('visibility', 'visible');
    if (clientX === undefined) {
      const r = s.getBoundingClientRect();
      clientX = r.left + (cx / W) * r.width;
      clientY = r.top + r.height * 0.3;
    }
    const end = Date.parse(b.start) + d.window.bucketMs;
    showTooltip(
      `${fmtClock(b.start, withSeconds)} – ${fmtClock(end, withSeconds)}`,
      ['dead', 'retry', 'succeeded'].map((k) => ({ color: OUTCOMES[k].color, value: fmtInt(b[k]), label: OUTCOMES[k].label })),
      clientX,
      clientY,
    );
  };
  const hide = () => {
    crosshair.setAttribute('visibility', 'hidden');
    hideTooltip();
  };
  hit.addEventListener('pointermove', (e) => {
    const r = s.getBoundingClientRect();
    const px = ((e.clientX - r.left) / r.width) * W;
    show(Math.max(0, Math.min(n - 1, Math.floor((px - m.l) / slot))), e.clientX, e.clientY);
  });
  hit.addEventListener('pointerleave', hide);
  s.addEventListener('focus', () => show(state.timelineIndex ?? n - 1));
  s.addEventListener('blur', hide);
  s.addEventListener('keydown', (e) => {
    const delta = { ArrowLeft: -1, ArrowRight: 1, Home: -Infinity, End: Infinity }[e.key];
    if (delta === undefined) return;
    e.preventDefault();
    show(Math.max(0, Math.min(n - 1, (state.timelineIndex ?? n - 1) + delta)));
  });

  host.replaceChildren(s);

  // Table view (the WCAG-clean twin of the chart).
  $('#attempts-table').replaceChildren(
    el('table', {},
      el('thead', {}, el('tr', {}, el('th', {}, 'Period starting'), ...['succeeded', 'retry', 'dead'].map((k) => el('th', { class: 'num' }, OUTCOMES[k].label)))),
      el('tbody', {}, buckets.filter((b) => b.succeeded + b.retry + b.dead > 0).reverse().map((b) =>
        el('tr', {}, el('td', {}, fmtClock(b.start, withSeconds)), el('td', { class: 'num' }, fmtInt(b.succeeded)), el('td', { class: 'num' }, fmtInt(b.retry)), el('td', { class: 'num' }, fmtInt(b.dead))),
      )),
    ),
  );
}

function segmentedBar(parts) {
  const total = parts.reduce((sum, p) => sum + p.value, 0);
  const bar = el('div', { class: `segbar${total ? '' : ' empty-bar'}`, 'aria-hidden': 'true' });
  for (const p of parts) {
    if (!p.value) continue;
    const seg = el('span');
    seg.style.flex = `${p.value} 1 0`;
    seg.style.background = p.color;
    seg.addEventListener('pointermove', (e) => showTooltip(p.label, [{ color: p.color, value: fmtInt(p.value), label: `${fmtPct(p.value / total)} of jobs` }], e.clientX, e.clientY));
    seg.addEventListener('pointerleave', hideTooltip);
    bar.append(seg);
  }
  return bar;
}

function renderPipeline(d) {
  $('#pipeline-legend').replaceChildren(...legendItems(Object.values(JOB_STATES)));
  const statuses = Object.keys(JOB_STATES);
  $('#pipeline').replaceChildren(
    el('table', {},
      el('thead', {}, el('tr', {},
        el('th', {}, 'Job'), el('th', {}, 'Status split'),
        ...statuses.map((s) => el('th', { class: 'num' }, JOB_STATES[s].label)),
        el('th', { class: 'num' }, 'Attempts'), el('th', { class: 'num' }, 'Failure rate'),
        el('th', { class: 'num' }, 'p50 run time'), el('th', { class: 'num' }, 'p95 run time'),
      )),
      el('tbody', {}, d.pipeline.map((t) => el('tr', {},
        el('td', {}, JOB_LABELS[t.type] ?? t.type),
        el('td', {}, segmentedBar(statuses.map((s) => ({ label: `${JOB_LABELS[t.type]} · ${JOB_STATES[s].label}`, value: t[s], color: JOB_STATES[s].color })))),
        ...statuses.map((s) => el('td', { class: 'num' }, fmtInt(t[s]))),
        el('td', { class: 'num' }, fmtInt(t.attempts)),
        el('td', { class: 'num' }, fmtPct(t.failureRate)),
        el('td', { class: 'num' }, fmtDuration(t.durationMs.p50)),
        el('td', { class: 'num' }, fmtDuration(t.durationMs.p95)),
      ))),
    ),
  );
}

/** "RetryableError: POST /x responded 503: ..." -> "POST /x responded 503: ..." (the outcome column says which kind). */
const shortError = (msg) => (msg ?? '').replace(/^[A-Za-z]+Error: /, '');

function emptyState(text) {
  return el('div', { class: 'empty' }, icon('check', 'var(--good)'), text);
}

function renderDead(d) {
  const now = Date.parse(d.generatedAt);
  if (!d.deadJobs.length) return $('#dead').replaceChildren(emptyState('No dead jobs'));
  $('#dead').replaceChildren(
    el('table', {},
      el('thead', {}, el('tr', {}, el('th', {}, 'Job'), el('th', {}, 'Order'), el('th', { class: 'num' }, 'Tries'), el('th', {}, 'Last error'), el('th', {}, 'Died'), el('th', {}, el('span', { class: 'visually-hidden' }, 'Action')))),
      el('tbody', {}, d.deadJobs.map((j) => el('tr', {},
        el('td', {}, JOB_LABELS[j.type] ?? j.type),
        el('td', { class: 'mono' }, j.orderId),
        el('td', { class: 'num' }, fmtInt(j.attempts)),
        el('td', { class: 'err', title: j.lastError ?? '' }, shortError(j.lastError)),
        el('td', {}, fmtAgo(j.diedAt, now)),
        el('td', {}, el('button', { type: 'button', class: 'small', 'aria-label': `Retry ${JOB_LABELS[j.type]} for ${j.orderId}`, onclick: (e) => retryJob(j.id, e.currentTarget) }, 'Retry')),
      ))),
    ),
  );
}

function renderFailures(d) {
  const now = Date.parse(d.generatedAt);
  if (!d.recentFailures.length) return $('#failures').replaceChildren(emptyState('No failed attempts in this window'));
  $('#failures').replaceChildren(
    el('table', {},
      el('thead', {}, el('tr', {}, el('th', {}, 'When'), el('th', {}, 'Job'), el('th', {}, 'Order'), el('th', { class: 'num' }, 'Try'), el('th', {}, 'Outcome'), el('th', {}, 'Error'))),
      el('tbody', {}, d.recentFailures.map((f) => el('tr', {},
        el('td', {}, fmtAgo(f.at, now)),
        el('td', {}, JOB_LABELS[f.type] ?? f.type),
        el('td', { class: 'mono' }, f.orderId),
        el('td', { class: 'num' }, fmtInt(f.attempt)),
        el('td', {}, statusLabel(OUTCOMES[f.outcome], OUTCOMES[f.outcome].short)),
        el('td', { class: 'err', title: f.error ?? '' }, shortError(f.error)),
      ))),
    ),
  );
}

function renderOrders(d) {
  const now = Date.parse(d.generatedAt);
  if (!d.recentOrders.length) return $('#orders').replaceChildren(el('div', { class: 'empty' }, 'No orders yet'));
  $('#orders').replaceChildren(
    el('table', {},
      el('thead', {}, el('tr', {}, el('th', {}, 'Order'), el('th', {}, 'Customer'), el('th', { class: 'num' }, 'Total'), el('th', {}, 'Status'), el('th', {}, 'Jobs'), el('th', {}, 'Placed'))),
      el('tbody', {}, d.recentOrders.map((o) => el('tr', {},
        el('td', { class: 'mono' }, o.id),
        el('td', {}, o.customerEmail),
        el('td', { class: 'num' }, fmtMoney(o.totalCents, o.currency)),
        el('td', {}, orderStatus(o)),
        el('td', {}, jobDots(o.jobs)),
        el('td', {}, fmtAgo(o.createdAt, now)),
      ))),
    ),
  );
}

function orderStatus(o) {
  const def = ORDER_STATUSES[o.status];
  let text = o.status === 'cancelled' ? CANCEL_REASONS[o.cancelReason] ?? def.label : def.label;
  if (o.paymentStatus === 'refunded') text += ' · refunded';
  if (o.paymentStatus === 'refunding') text += ' · refunding';
  return statusLabel(def, text);
}

function jobDots(jobs) {
  const wrap = el('span', { class: 'dots' });
  wrap.append(el('span', { class: 'visually-hidden' }, jobs.map((j) => `${JOB_LABELS[j.type]}: ${DOT_STATES[j.status]?.label ?? j.status}`).join('; ')));
  for (const j of jobs) {
    // An icon rather than a plain dot, so the state reads by shape too, not colour alone.
    const def = DOT_STATES[j.status] ?? { label: j.status, color: 'var(--cancelled)', icon: 'dash' };
    const dot = el('span', { class: 'dot', 'aria-hidden': 'true' }, icon(def.icon, def.color, def));
    dot.addEventListener('pointermove', (e) =>
      showTooltip(JOB_LABELS[j.type], [{ color: def.color, value: def.label, label: `${j.attempts} attempt${j.attempts === 1 ? '' : 's'}` }], e.clientX, e.clientY));
    dot.addEventListener('pointerleave', hideTooltip);
    wrap.append(dot);
  }
  return wrap;
}

function renderStock(d) {
  $('#stock').replaceChildren(
    el('div', { class: 'meters' }, d.stock.map((p) => {
      const committed = p.reserved + p.pendingReservation;
      const ratio = p.onHand ? Math.min(1, committed / p.onHand) : 1;
      const level = p.available === 0 ? 'critical' : ratio >= 0.8 ? 'warning' : '';
      const meter = el('div', {
        class: `meter ${level}`, role: 'meter', 'aria-valuemin': '0', 'aria-valuemax': String(p.onHand), 'aria-valuenow': String(Math.min(committed, p.onHand)),
        'aria-label': `${p.name}: ${committed} of ${p.onHand} committed`,
      });
      const fill = el('span');
      fill.style.width = `${(ratio * 100).toFixed(1)}%`;
      meter.append(fill);
      const statusNote = level === 'critical'
        ? statusLabel({ label: 'Sold out', color: 'var(--critical)', icon: 'alert' })
        : level === 'warning'
          ? statusLabel({ label: 'Low stock', color: 'var(--warning)', icon: 'alert', darkGlyph: true })
          : null;
      return el('div', { class: 'meter-row' },
        el('div', { class: 'meter-name' }, p.name, el('small', { class: 'mono' }, p.sku)),
        meter,
        el('div', { class: 'meter-figure' },
          statusNote ?? el('span', {}, `${fmtInt(p.available)} available`),
          el('div', { class: 'subtle' }, `${fmtInt(committed)} of ${fmtInt(p.onHand)} committed`)),
      );
    })),
  );
}

function renderWorkers(d) {
  const now = Date.parse(d.generatedAt);
  if (!d.workers.length) return $('#workers').replaceChildren(el('div', { class: 'empty' }, 'No workers have registered a heartbeat'));
  $('#workers').replaceChildren(
    el('table', {},
      el('thead', {}, el('tr', {}, el('th', {}, 'Worker'), el('th', { class: 'num' }, 'Attempts'), el('th', { class: 'num' }, 'Success'), el('th', { class: 'num' }, 'Running'), el('th', {}, 'Last seen'))),
      el('tbody', {}, d.workers.map((w) => el('tr', {},
        el('td', { class: 'mono' }, w.id),
        el('td', { class: 'num' }, fmtInt(w.attempts)),
        el('td', { class: 'num' }, w.attempts ? fmtPct(w.succeeded / w.attempts) : '—'),
        el('td', { class: 'num' }, w.staleLeases
          ? statusLabel({ label: '', color: 'var(--warning)', icon: 'alert', darkGlyph: true }, `${w.running} (${w.staleLeases} expired)`)
          : fmtInt(w.running)),
        el('td', {}, w.lastSeen ? fmtAgo(w.lastSeen, now) : '—'),
      ))),
    ),
  );
}

function renderScheduled(d) {
  const now = Date.parse(d.generatedAt);
  if (!d.scheduledJobs.length) return $('#scheduled').replaceChildren(emptyState('No scheduled jobs registered yet: start a worker'));
  $('#scheduled').replaceChildren(
    el('table', {},
      el('thead', {}, el('tr', {}, el('th', {}, 'Job'), el('th', {}, 'Schedule'), el('th', {}, 'Last run'), el('th', {}, 'Result'), el('th', {}, 'Next run'), el('th', {}, el('span', { class: 'visually-hidden' }, 'Action')))),
      el('tbody', {}, d.scheduledJobs.map((j) => {
        const status = j.running ? 'running' : j.lastStatus;
        const result = j.problems.length ? j.problems.join(' · ') : j.lastError ?? summarize(j.lastResult);
        return el('tr', {},
          el('td', { class: 'mono' }, j.name),
          el('td', {}, j.schedule),
          el('td', {}, status ? statusLabel(RUN_STATUSES[status] ?? { label: status, color: 'var(--cancelled)', icon: 'dash' }, `${RUN_STATUSES[status]?.label ?? status} · ${fmtAgo(j.lastRunAt, now)}`) : 'Never'),
          el('td', { class: j.problems.length ? 'err problem' : 'err', title: result }, result),
          el('td', {}, j.running ? '—' : fmtIn(j.nextRunAt, now)),
          el('td', {}, el('button', { type: 'button', class: 'small', 'aria-label': `Run ${j.name} now`, onclick: (e) => runScheduled(j.name, e.currentTarget) }, 'Run now')),
        );
      })),
    ),
  );
}

function summarize(result) {
  if (!result) return '';
  return Object.entries(result).map(([k, v]) => `${k}: ${v}`).join(', ');
}

function render(d) {
  renderKpis(d);
  renderAttempts(d);
  renderPipeline(d);
  renderDead(d);
  renderFailures(d);
  renderOrders(d);
  renderStock(d);
  renderWorkers(d);
  renderScheduled(d);
}

// ---------- data ----------

function authHeaders() {
  return state.token ? { authorization: `Bearer ${state.token}` } : {};
}

function setUpdated(text) {
  $('#updated').textContent = text;
}

async function refresh() {
  if (state.inflight) return;
  state.inflight = true;
  // Hold the previous render; dim it only if the fetch is slow (no skeleton flash).
  const slow = setTimeout(() => $('#content').classList.add('stale'), 400);
  try {
    const res = await fetch(`/admin/stats?window=${encodeURIComponent(state.window)}`, { headers: authHeaders(), cache: 'no-store' });
    if (res.status === 401) {
      showAuth(state.token ? 'That token was not accepted.' : '');
      return;
    }
    if (!res.ok) throw new Error(`HTTP ${res.status}`);
    state.data = await res.json();
    hideAuth();
    render(state.data);
    setUpdated(`${state.paused ? 'Paused' : 'Live'} · updated ${fmtClock(state.data.generatedAt, true)}${state.paused ? '' : ` · refreshes every ${REFRESH_MS / 1000} s`}`);
  } catch (err) {
    setUpdated(`Can't reach the API (${err.message}). ${state.data ? 'Showing the last data received.' : ''}`);
  } finally {
    clearTimeout(slow);
    $('#content').classList.remove('stale');
    state.inflight = false;
  }
}

async function retryJob(id, button) {
  button.disabled = true;
  button.textContent = 'Retrying…';
  try {
    const res = await fetch(`/admin/jobs/${id}/retry`, { method: 'POST', headers: authHeaders() });
    if (!res.ok) {
      const body = await res.json().catch(() => ({}));
      throw new Error(body.error?.message ?? `HTTP ${res.status}`);
    }
  } catch (err) {
    button.disabled = false;
    button.textContent = 'Retry';
    setUpdated(`Retry failed: ${err.message}`);
    return;
  }
  await refresh();
}

async function runScheduled(name, button) {
  button.disabled = true;
  button.textContent = 'Queued…';
  try {
    const res = await fetch(`/admin/scheduled/${encodeURIComponent(name)}/run`, { method: 'POST', headers: authHeaders() });
    if (!res.ok) {
      const body = await res.json().catch(() => ({}));
      throw new Error(body.error?.message ?? `HTTP ${res.status}`);
    }
  } catch (err) {
    button.disabled = false;
    button.textContent = 'Run now';
    setUpdated(`Run failed: ${err.message}`);
  }
}

function showAuth(message) {
  $('#auth').hidden = false;
  $('#content').hidden = true;
  $('#auth-error').textContent = message;
  $('#token').focus();
  setUpdated('Locked');
}
function hideAuth() {
  $('#auth').hidden = true;
  $('#content').hidden = false;
}

// ---------- wiring ----------

function setWindow(key) {
  state.window = key;
  state.timelineIndex = null;
  localStorage.setItem('dashboard.window', key);
  for (const b of document.querySelectorAll('[data-window]')) b.setAttribute('aria-checked', String(b.dataset.window === key));
  refresh();
}

document.addEventListener('DOMContentLoaded', () => {
  if (!['15m', '1h', '24h'].includes(state.window)) state.window = '15m';
  for (const b of document.querySelectorAll('[data-window]')) {
    b.setAttribute('aria-checked', String(b.dataset.window === state.window));
    b.addEventListener('click', () => setWindow(b.dataset.window));
  }
  $('#pause').addEventListener('click', (e) => {
    state.paused = !state.paused;
    e.currentTarget.setAttribute('aria-pressed', String(state.paused));
    e.currentTarget.textContent = state.paused ? 'Resume' : 'Pause';
    if (!state.paused) refresh();
    else if (state.data) setUpdated(`Paused · showing data from ${fmtClock(state.data.generatedAt, true)}`);
  });
  $('#attempts-table-toggle').addEventListener('click', (e) => {
    const table = $('#attempts-table');
    table.hidden = !table.hidden;
    e.currentTarget.setAttribute('aria-expanded', String(!table.hidden));
    e.currentTarget.textContent = table.hidden ? 'Table' : 'Hide table';
  });
  $('#auth').addEventListener('submit', (e) => {
    e.preventDefault();
    state.token = $('#token').value.trim();
    sessionStorage.setItem('dashboard.token', state.token);
    refresh();
  });
  new ResizeObserver(() => state.data && renderAttempts(state.data)).observe($('#attempts-plot'));

  refresh();
  setInterval(() => {
    if (!state.paused && !document.hidden) refresh();
  }, REFRESH_MS);
});
