'use strict';

const WINDOW_MS = 60000;
const RATES = [[0, 'Off'], [200, '200/s'], [1000, '1,000/s'], [3000, '3,000/s']];
const LAYERS = ['Memtable', 'Level 0', 'Level 1', 'Level 2', 'Level 3'];
const MARKED = new Set(['kill', 'start', 'isolate', 'rejoin', 'leader']);

const $ = (id) => document.getElementById(id);
const integer = new Intl.NumberFormat('en-US', { maximumFractionDigits: 0 });
const clock = new Intl.DateTimeFormat([], { hour: '2-digit', minute: '2-digit', second: '2-digit', hour12: false });

const state = { nodes: [], samples: [], events: [], rate: null };
const lastStatus = new Map();
const lastApplied = new Map();
const cards = new Map();
let hoverTime = null;

function el(tag, attributes = {}, ...children) {
  const node = document.createElement(tag);
  for (const [name, value] of Object.entries(attributes)) {
    if (name === 'class') node.className = value;
    else node.setAttribute(name, value);
  }
  node.append(...children);
  return node;
}

function svg(tag, attributes = {}, text) {
  const node = document.createElementNS('http://www.w3.org/2000/svg', tag);
  for (const [name, value] of Object.entries(attributes)) node.setAttribute(name, value);
  if (text !== undefined) node.textContent = text;
  return node;
}

function bytes(n) {
  if (n < 1024) return `${n} B`;
  if (n < 1024 * 1024) return `${(n / 1024).toFixed(0)} KB`;
  if (n < 1024 ** 3) return `${(n / 1024 / 1024).toFixed(1)} MB`;
  return `${(n / 1024 ** 3).toFixed(2)} GB`;
}

function compact(n) {
  if (n >= 1e6) return `${+(n / 1e6).toFixed(1)}M`;
  if (n >= 1e4) return `${+(n / 1e3).toFixed(1)}K`;
  return integer.format(n);
}

function milliseconds(n) {
  if (n === 0) return '0 ms';
  if (n >= 1000) return `${+(n / 1000).toFixed(1)} s`;
  return n >= 10 ? `${integer.format(n)} ms` : `${n.toFixed(1)} ms`;
}

async function send(method, path, body) {
  const response = await fetch(path, { method, body, headers: { 'X-Strata-Dashboard': '1' } });
  const reply = await response.json();
  if (!response.ok) throw new Error(reply.error || `Request failed (${response.status})`);
  return reply;
}

// Nodes ---------------------------------------------------------------------------------------

function makeCard(id) {
  const card = el('article', { class: 'node' });
  const badge = el('span', { class: 'state' });
  const dot = el('span', { class: 'dot', style: `background: var(--node-${id})` });
  const core = el('div', { class: 'core', 'aria-hidden': 'true' });
  const rows = LAYERS.map((name, i) => {
    const swatch = el('span', { class: 'swatch', style: `background: var(--layer-${i})` });
    const files = el('td');
    const size = el('td');
    const row = el('tr', {}, el('td', {}, swatch, name), files, size);
    const band = el('i', { style: `background: var(--layer-${i}); height: 0` });
    core.append(band);
    return { row, files, size, band };
  });
  const facts = {};
  const list = el('dl', { class: 'facts' });
  for (const [key, label] of [['applied', 'Last entry applied'], ['behind', 'Behind the leader'], ['log', 'Entries kept in the log']]) {
    facts[key] = el('dd', {}, '–');
    list.append(el('dt', {}, label), facts[key]);
  }
  const power = el('button', { type: 'button' });
  const network = el('button', { type: 'button' });
  const act = (button) => async () => {
    button.disabled = true;
    try {
      await send('POST', `/api/nodes/${id}/${button.dataset.action}`);
    } catch (error) {
      $('summary').textContent = error.message;
    }
    button.disabled = false;
  };
  power.addEventListener('click', act(power));
  network.addEventListener('click', act(network));
  card.append(
    el('div', { class: 'node-head' }, dot, el('h3', {}, `Node ${id}`), badge),
    el('div', { class: 'node-body' }, core,
      el('div', {}, el('table', { class: 'layers' }, el('tbody', {}, ...rows.map((r) => r.row))), list)),
    el('div', { class: 'actions' }, power, network));
  $('nodes').append(card);
  return { card, badge, rows, facts, power, network };
}

function frontier() {
  return Math.max(0, ...state.nodes.map((n) => (n.status ? n.status.commit : 0)));
}

function renderNode(node) {
  if (!cards.has(node.id)) cards.set(node.id, makeCard(node.id));
  const ui = cards.get(node.id);
  if (node.status) lastStatus.set(node.id, node.status);
  const status = lastStatus.get(node.id);
  const leads = node.running && !node.isolated && node.status?.role === 'leader';

  ui.card.classList.toggle('leader', leads);
  ui.card.classList.toggle('off', !node.running);
  const [text, kind] = !node.running ? ['✕ Down', 'down']
    : !node.status ? ['Starting', 'sync']
    : node.isolated ? ['Cut off', 'cut']
    : leads ? ['Leader', 'lead']
    : node.catching_up ? ['Catching up', 'sync']
    : node.status.role === 'follower' ? ['Follower', '']
    : ['Campaigning', 'sync'];
  ui.badge.textContent = text;
  ui.badge.className = `state ${kind}`;

  if (status) {
    const levels = status.storage.levels;
    // A killed process loses its memtable; the logs bring it back.
    const layers = [{ bytes: node.running ? status.storage.memtable_bytes : 0 },
      ...levels.slice(0, 3),
      { files: levels.slice(3).reduce((s, l) => s + l.files, 0), bytes: levels.slice(3).reduce((s, l) => s + l.bytes, 0) }];
    const scale = 150 / Math.max(150 / 24, layers.reduce((sum, l) => sum + Math.sqrt(l.bytes / 1e5), 0));
    layers.forEach((layer, i) => {
      const row = ui.rows[i];
      row.row.className = layer.bytes ? '' : 'empty';
      row.files.textContent = layer.files ? `${layer.files} ${layer.files === 1 ? 'file' : 'files'}` : '';
      row.size.textContent = layer.bytes ? bytes(layer.bytes) : '–';
      row.band.hidden = !layer.bytes;
      row.band.style.height = `${Math.sqrt(layer.bytes / 1e5) * scale}px`;
    });
    const behind = Math.max(0, frontier() - status.applied);
    ui.facts.applied.textContent = integer.format(status.applied);
    ui.facts.behind.textContent = leads ? '–' : integer.format(behind);
    ui.facts.log.textContent = integer.format(status.log_last - status.log_first + 1);
  }

  ui.power.textContent = node.running ? 'Kill process' : 'Start';
  ui.power.dataset.action = node.running ? 'kill' : 'start';
  ui.power.className = node.running ? 'kill' : 'start';
  ui.network.textContent = node.isolated ? 'Reconnect' : 'Cut network';
  ui.network.dataset.action = node.isolated ? 'rejoin' : 'isolate';
  ui.network.disabled = !node.running || !node.status;
}

function renderSummary() {
  const total = state.nodes.length;
  const connected = state.nodes.filter((n) => n.running && n.status && !n.isolated);
  const leader = connected.find((n) => n.status.role === 'leader');
  const majority = Math.floor(total / 2) + 1;
  let text;
  if (connected.length < majority) {
    text = `${connected.length} of ${total} nodes connected. Writes wait until ${majority} are back.`;
  } else if (!leader) {
    text = 'Electing a new leader.';
  } else {
    text = `${connected.length} of ${total} nodes connected. Node ${leader.id} leads term ${leader.status.term}.`;
  }
  if ($('summary').textContent !== text) $('summary').textContent = text;
}

// Charts --------------------------------------------------------------------------------------

function lagSeries() {
  return state.nodes.map((n) => ({
    label: `Node ${n.id}`,
    color: `var(--node-${n.id})`,
    values: state.samples.map((s) => s.lag[n.id] ?? null),
  }));
}

const CHARTS = [
  { id: 'chart-writes', format: compact, floor: 100, series: () => [{ label: 'Writes/s', color: 'var(--measure)', area: true, values: state.samples.map((s) => s.writes) }] },
  { id: 'chart-latency', format: milliseconds, floor: 10, series: () => [{ label: 'p99 latency', color: 'var(--measure)', values: state.samples.map((s) => (s.writes ? s.p99 : null)) }] },
  { id: 'chart-lag', format: compact, floor: 100, series: lagSeries },
];

function niceMax(value) {
  const power = 10 ** Math.floor(Math.log10(value));
  return [1, 2, 4, 5, 10].map((m) => m * power).find((m) => m >= value);
}

function drawChart(chart) {
  const figure = $(chart.id);
  const width = figure.clientWidth;
  if (!width) return;
  const height = 132, left = 58, right = 6, top = 10, bottom = 20;
  const end = state.samples.at(-1)?.t ?? Date.now();
  const x = (t) => left + (1 - (end - t) / WINDOW_MS) * (width - left - right);
  const series = chart.series();
  const max = niceMax(Math.max(chart.floor, ...series.flatMap((s) => s.values.filter((v) => v !== null))));
  const y = (v) => height - bottom - (v / max) * (height - top - bottom);

  const root = svg('svg', { viewBox: `0 0 ${width} ${height}`, role: 'img', 'aria-label': figure.querySelector('figcaption').textContent });
  for (const tick of [0, max / 2, max]) {
    root.append(svg('line', { class: tick ? 'grid' : 'base', x1: left, x2: width - right, y1: y(tick), y2: y(tick) }));
    root.append(svg('text', { x: left - 8, y: y(tick) + 4, 'text-anchor': 'end' }, chart.format(tick)));
  }
  for (const seconds of width < 480 ? [60, 30, 0] : [60, 45, 30, 15, 0]) {
    const anchor = seconds === 60 ? 'start' : seconds === 0 ? 'end' : 'middle';
    root.append(svg('text', { x: x(end - seconds * 1000), y: height - 4, 'text-anchor': anchor }, seconds ? `${seconds}s ago` : 'now'));
  }
  for (const event of state.events) {
    if (MARKED.has(event.kind) && event.t > end - WINDOW_MS && event.t <= end) {
      root.append(svg('line', { class: 'event-line', x1: x(event.t), x2: x(event.t), y1: top - 4, y2: height - bottom }));
    }
  }
  for (const s of series) {
    let line = '', area = '', open = false, start = 0, previous = 0;
    state.samples.forEach((sample, i) => {
      const v = s.values[i];
      const px = x(sample.t);
      if (v === null) {
        if (open) area += `L${previous} ${y(0)}L${start} ${y(0)}Z`;
        open = false;
        return;
      }
      line += `${open ? 'L' : 'M'}${px.toFixed(1)} ${y(v).toFixed(1)}`;
      area += `${open ? 'L' : 'M'}${px.toFixed(1)} ${y(v).toFixed(1)}`;
      if (!open) start = px;
      previous = px;
      open = true;
    });
    if (open) area += `L${previous} ${y(0)}L${start} ${y(0)}Z`;
    if (s.area) root.append(svg('path', { d: area, style: `fill: ${s.color}; opacity: 0.1` }));
    root.append(svg('path', { d: line, style: `fill: none; stroke: ${s.color}; stroke-width: 2; stroke-linejoin: round; stroke-linecap: round` }));
  }
  const index = hoverIndex();
  if (index >= 0) {
    const px = x(state.samples[index].t);
    root.append(svg('line', { class: 'cross', x1: px, x2: px, y1: top, y2: height - bottom }));
    for (const s of series) {
      if (s.values[index] === null) continue;
      root.append(svg('circle', { cx: px, cy: y(s.values[index]), r: 4, style: `fill: ${s.color}; stroke: var(--surface); stroke-width: 2` }));
    }
  }
  figure.querySelector('svg')?.remove();
  figure.append(root);
}

function hoverIndex() {
  if (hoverTime === null || !state.samples.length) return -1;
  const target = state.samples.at(-1).t - hoverTime;
  let best = 0;
  state.samples.forEach((s, i) => {
    if (Math.abs(s.t - target) < Math.abs(state.samples[best].t - target)) best = i;
  });
  return best;
}

function renderTooltip() {
  const tip = $('tooltip');
  const index = hoverIndex();
  tip.hidden = index < 0;
  if (index < 0) return;
  const sample = state.samples[index];
  const line = (label, value) => el('div', {}, el('span', {}, label), el('b', {}, value));
  const nearby = state.events.filter((e) => Math.abs(e.t - sample.t) < 400);
  tip.replaceChildren(
    line('Time', clock.format(sample.t)),
    line('Writes/s', integer.format(sample.writes)),
    line('p99 latency', sample.writes ? milliseconds(sample.p99) : '–'),
    ...state.nodes.map((n) => line(`Node ${n.id} behind`, sample.lag[n.id] === undefined ? '–' : integer.format(sample.lag[n.id]))),
    ...nearby.map((e) => el('p', {}, e.text)));
}

function renderCharts() {
  CHARTS.forEach(drawChart);
  renderTooltip();
}

function renderTable() {
  if (!document.querySelector('.table-view').open) return;
  const head = el('tr', {}, ...['Time', 'Writes/s', 'p50', 'p99', ...state.nodes.map((n) => `Node ${n.id} behind`)].map((t) => el('th', {}, t)));
  const rows = state.samples.slice(-60).reverse().map((s) => el('tr', {},
    ...[clock.format(s.t), integer.format(s.writes), milliseconds(s.p50), milliseconds(s.p99),
      ...state.nodes.map((n) => (s.lag[n.id] === undefined ? '–' : integer.format(s.lag[n.id])))].map((t) => el('td', {}, t))));
  $('table').replaceChildren(el('thead', {}, head), el('tbody', {}, ...rows));
}

for (const chart of CHARTS) {
  const figure = $(chart.id);
  figure.addEventListener('pointermove', (event) => {
    const box = figure.getBoundingClientRect();
    const share = (event.clientX - box.left - 58) / (box.width - 64);
    hoverTime = (1 - Math.min(1, Math.max(0, share))) * WINDOW_MS;
    renderCharts();
    const tip = $('tooltip');
    const panel = tip.parentElement.getBoundingClientRect();
    const px = event.clientX - panel.left;
    tip.style.left = `${px > panel.width / 2 ? px - tip.offsetWidth - 16 : px + 16}px`;
    tip.style.top = `${Math.min(event.clientY - panel.top - 20, panel.height - tip.offsetHeight - 8)}px`;
  });
  figure.addEventListener('pointerleave', () => {
    hoverTime = null;
    renderCharts();
  });
}
window.addEventListener('resize', renderCharts);
document.querySelector('.table-view').addEventListener('toggle', renderTable);

// Stream --------------------------------------------------------------------------------------

function addSample(sample) {
  // A dead node keeps the position it had, so its lag grows until it returns.
  for (const [id, applied] of Object.entries(sample.applied)) lastApplied.set(+id, applied);
  const newest = Math.max(0, ...lastApplied.values());
  sample.lag = {};
  for (const [id, applied] of lastApplied) sample.lag[id] = newest - applied;
  state.samples.push(sample);
}

function receive(update) {
  state.nodes = update.nodes;
  update.samples.forEach(addSample);
  const cutoff = (state.samples.at(-1)?.t ?? 0) - WINDOW_MS;
  while (state.samples.length && state.samples[0].t < cutoff) state.samples.shift();

  for (const event of update.events) {
    state.events.push(event);
    $('events').prepend(el('li', {}, el('time', {}, clock.format(event.t)), el('span', {}, event.text)));
  }
  while ($('events').children.length > 60) $('events').lastChild.remove();
  if (state.events.length > 60) state.events.splice(0, state.events.length - 60);

  const { acknowledged, verified, lost } = update.totals;
  $('acked').textContent = integer.format(acknowledged);
  $('verified').textContent = integer.format(verified);
  $('lost').textContent = integer.format(lost);
  $('verdict').classList.toggle('bad', lost > 0);

  if (state.rate !== update.rate) {
    state.rate = update.rate;
    for (const button of $('rates').children) button.setAttribute('aria-pressed', String(+button.value === state.rate));
  }
  if (!$('legend').children.length) {
    $('legend').append(
      ...state.nodes.map((n) => el('li', {}, el('i', { style: `background: var(--node-${n.id})` }), `Node ${n.id}`)),
      el('li', {}, el('i', { class: 'event' }), 'Event'));
  }
  state.nodes.forEach(renderNode);
  renderSummary();
  renderCharts();
  renderTable();
}

function connect() {
  const stream = new EventSource('/api/stream');
  let first = true;
  stream.onmessage = (message) => {
    if (first) {
      state.samples = [];
      state.events = [];
      lastApplied.clear();
      $('events').replaceChildren();
      first = false;
    }
    receive(JSON.parse(message.data));
  };
  stream.onerror = () => {
    $('summary').textContent = 'Lost the connection to the dashboard server. Retrying.';
    stream.close();
    setTimeout(connect, 1000);
  };
}

for (const [rate, label] of RATES) {
  const button = el('button', { type: 'button', value: rate, 'aria-pressed': 'false' }, label);
  button.addEventListener('click', () => send('POST', `/api/load?rate=${rate}`));
  $('rates').append(button);
}

$('key-form').addEventListener('submit', async (event) => {
  event.preventDefault();
  const action = event.submitter?.value ?? 'put';
  const key = $('key').value;
  const result = $('key-result');
  if (!key) {
    result.textContent = 'Enter a key first.';
    return;
  }
  const path = `/api/kv/${encodeURIComponent(key)}`;
  const started = performance.now();
  result.textContent = 'Waiting for a majority…';
  try {
    const reply = action === 'put' ? await send('PUT', path, $('value').value)
      : await send(action === 'get' ? 'GET' : 'DELETE', path);
    const took = milliseconds(performance.now() - started);
    const code = (text) => el('code', {}, text);
    if (action === 'get') result.replaceChildren(code(key), ' is ', code(reply.value), `, read in ${took}.`);
    else result.replaceChildren(action === 'put' ? 'Stored ' : 'Deleted ', code(key), ` on a majority in ${took}.`);
  } catch (error) {
    result.textContent = `${error.message}.`;
  }
});

connect();
