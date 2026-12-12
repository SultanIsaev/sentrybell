'use strict';

const $ = id => document.getElementById(id);
const savedWorkspace = 'sentrybell.workspace';
const savedRecentWorkspaces = 'sentrybell.recentWorkspaces';
const recentWorkspaceLimit = 5;
const pageSize = 50;
const historyLimit = 10000;
const routeInfo = {
  overview: ['Overview', 'Manage your market alerts and see what fired.'],
  rules: ['Active rules', 'Review the conditions you’re watching.'],
  history: ['Alert history', 'Newest events first. Times are shown in UTC.'],
};
const operators = {
  crosses_above: 'crosses above', crosses_below: 'crosses below', gt: 'is above',
  gte: 'is at least', lt: 'is below', lte: 'is at most',
};
const indicatorNames = {sma: 'SMA', ema: 'EMA', rsi: 'RSI', macd: 'MACD', bbands: 'Bollinger Bands', roc: 'ROC'};
const formatTime = new Intl.DateTimeFormat('en', {month: 'short', day: 'numeric', hour: '2-digit', minute: '2-digit', second: '2-digit', hourCycle: 'h23', timeZone: 'UTC'});
const state = {
  scope: initialWorkspace(), recentWorkspaces: recentWorkspaces(), page: '', rules: [], alerts: [], days: 7,
  scopeVersion: 0, rulesVersion: 0, historyVersion: 0, rulesLoading: true, alertsLoading: true,
  rulesError: '', alertsError: '', query: '', type: 'all', limit: pageSize,
  socket: null, reconnect: null, delay: 1000, pending: null, liveBatch: [], liveTimer: null,
};

function initialWorkspace() {
  try {
    const stored = localStorage.getItem(savedWorkspace);
    if (validWorkspace(stored)) return stored;
  } catch { /* Storage is optional. */ }
  return 'desk-' + crypto.randomUUID();
}

function validWorkspace(id) {
  return typeof id === 'string' && id.length > 0 && id === id.trim() && id !== '.' && id !== '..' &&
    new TextEncoder().encode(id).length <= 160 && !/[\/\\\p{Cc}]/u.test(id);
}

function recentWorkspaces() {
  try {
    const saved = JSON.parse(localStorage.getItem(savedRecentWorkspaces));
    if (Array.isArray(saved)) return [...new Set(saved.filter(validWorkspace))].slice(0, recentWorkspaceLimit);
  } catch { /* A missing or malformed list starts empty. */ }
  return [];
}

function remember(id) {
  state.recentWorkspaces = [id, ...state.recentWorkspaces.filter(saved => saved !== id)].slice(0, recentWorkspaceLimit);
  try {
    localStorage.setItem(savedWorkspace, id);
    localStorage.setItem(savedRecentWorkspaces, JSON.stringify(state.recentWorkspaces));
  } catch { /* The current session can still use the workspace. */ }
}

function escaped(value) {
  return String(value ?? '').replace(/[&<>"']/g, char => ({'&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;'}[char]));
}

function timeLabel(value) {
  const date = new Date(value);
  return Number.isNaN(date.getTime()) ? '—' : formatTime.format(date) + ' UTC';
}

function showMessage(node, message, error = false) {
  node.textContent = message;
  node.hidden = !message;
  node.classList.toggle('error', error);
}

async function request(path, options = {}, scope = state.scope) {
  const response = await fetch('/users/' + encodeURIComponent(scope) + path, {
    ...options,
    headers: options.body ? {'Content-Type': 'application/json'} : {},
    cache: 'no-store',
  });
  if (response.status === 204) return null;
  const payload = await response.json().catch(() => ({}));
  if (!response.ok) throw new Error(payload.error || `Request failed (HTTP ${response.status}).`);
  return payload;
}

function since() {
  return new Date(Date.now() - state.days * 24 * 60 * 60 * 1000).toISOString();
}

async function loadRules() {
  const version = ++state.rulesVersion;
  try {
    const result = await request('/rules');
    if (version !== state.rulesVersion) return;
    state.rules = result.rules;
    state.rulesError = '';
  } catch (error) {
    if (version !== state.rulesVersion) return;
    state.rulesError = error.message;
  }
  state.rulesLoading = false;
  renderContent();
}

async function loadAlerts() {
  const version = ++state.historyVersion;
  try {
    const result = await request('/alerts?since=' + encodeURIComponent(since()));
    if (version !== state.historyVersion) return;
    state.alerts = mergeAlerts(state.alerts, result.alerts);
    state.alertsError = '';
  } catch (error) {
    if (version !== state.historyVersion) return;
    state.alertsError = error.message;
  }
  state.alertsLoading = false;
  renderContent();
}

function mergeAlerts(existing, incoming) {
  const combined = new Map();
  for (const alert of [...existing, ...incoming]) {
    // The API emits RFC 3339 UTC. Pad the fractional part so string ordering
    // includes nanoseconds and treats omitted fractional seconds as zero.
    const [seconds, fraction = ''] = alert.triggered_at.slice(0, -1).split('.');
    combined.set(alert.alert_id, {alert, eventTime: seconds + '.' + fraction.padEnd(9, '0')});
  }
  const cutoff = Date.parse(since());
  return [...combined.values()].filter(item => Date.parse(item.alert.detected_at) >= cutoff)
    .sort((a, b) => descending(a.eventTime, b.eventTime) || descending(a.alert.alert_id, b.alert.alert_id))
    .slice(0, historyLimit).map(item => item.alert);
}

function descending(a, b) {
  return a === b ? 0 : a > b ? -1 : 1;
}

function liveStatus(text, online = false) {
  $('live-label').textContent = text;
  $('live-dot').classList.toggle('online', online);
}

function disconnect() {
  clearTimeout(state.reconnect);
  clearTimeout(state.liveTimer);
  state.liveTimer = null;
  state.liveBatch = [];
  const socket = state.socket;
  state.socket = null;
  if (socket) socket.close();
}

function connect() {
  if (document.hidden || state.socket) return;
  liveStatus('Connecting live updates');
  const protocol = location.protocol === 'https:' ? 'wss:' : 'ws:';
  const socket = new WebSocket(`${protocol}//${location.host}/users/${encodeURIComponent(state.scope)}/alerts/live`);
  state.socket = socket;
  socket.addEventListener('open', () => {
    if (state.socket !== socket) return;
    liveStatus('Live updates on', true);
    state.delay = 1000;
    void loadAlerts();
  });
  socket.addEventListener('message', event => {
    if (state.socket !== socket) return;
    try {
      const alert = JSON.parse(event.data);
      if (!alert.alert_id) return;
      state.liveBatch.push(alert);
      if (state.liveTimer === null) {
        state.liveTimer = setTimeout(() => {
          state.alerts = mergeAlerts(state.alerts, state.liveBatch);
          state.liveBatch = [];
          state.liveTimer = null;
          if (state.page !== 'rules') renderContent();
        }, 150);
      }
    } catch { /* Periodic history refresh recovers missed messages. */ }
  });
  socket.addEventListener('close', () => {
    if (state.socket !== socket) return;
    state.socket = null;
    liveStatus('Refreshing from history');
    state.reconnect = setTimeout(connect, state.delay);
    state.delay = Math.min(state.delay * 2, 30000);
  });
}

function switchWorkspace(id) {
  disconnect();
  state.scope = id;
  state.scopeVersion++;
  state.rulesVersion++;
  state.historyVersion++;
  state.delay = 1000;
  state.rules = [];
  state.alerts = [];
  state.rulesLoading = true;
  state.alertsLoading = true;
  state.rulesError = '';
  state.alertsError = '';
  state.query = '';
  state.type = 'all';
  state.days = 7;
  state.limit = pageSize;
  const label = $('workspace-label');
  label.textContent = /^desk-[0-9a-f-]{36}$/.test(id) ? `Workspace · ${id.slice(5, 11)}` : id;
  $('open-workspace').title = id;
  remember(id);
  showMessage($('notice'), '');
  drawPage();
  void loadRules();
  void loadAlerts();
  connect();
}

function tests(condition) {
  if (!condition || typeof condition !== 'object') return [];
  if (Array.isArray(condition.all)) return condition.all.flatMap(tests);
  if (Array.isArray(condition.any)) return condition.any.flatMap(tests);
  return [condition];
}

function hasStreamIndicator(condition) {
  return tests(condition).some(test => [test.left, test.right].some(item => item?.indicator && item.indicator.interval !== '1day'));
}

function ruleMode(rule) {
  if (rule.condition.news) return ['News', 'news'];
  if (tests(rule.condition).some(test => [test.left, test.right].some(item => item?.field || item?.indicator?.interval === '1day'))) return ['Daily', 'daily'];
  return ['Stream', 'live'];
}

function operandLabel(operand) {
  if (!operand) return '…';
  if (operand.price) return 'Price';
  if (operand.indicator) {
    const {name, interval, time_period, output, field} = operand.indicator;
    const line = output || field;
    return `${indicatorNames[name] || name}${time_period ? ` (${time_period})` : ''}${line ? ` · ${line.replaceAll('_', ' ')}` : ''}${interval ? ` · ${interval}` : ''}`;
  }
  if (operand.field) return operand.field;
  return typeof operand.value === 'number' ? String(operand.value) : '…';
}

function conditionLabel(condition, depth = 0) {
  if (!condition || typeof condition !== 'object') return 'Custom condition';
  if (condition.news) return 'New company press release';
  if (depth >= 3) return 'Grouped conditions';
  if (Array.isArray(condition.all)) return condition.all.map(child => conditionLabel(child, depth + 1)).join(' AND ');
  if (Array.isArray(condition.any)) return condition.any.map(child => conditionLabel(child, depth + 1)).join(' OR ');
  return `${operandLabel(condition.left)} ${operators[condition.op] || '…'} ${operandLabel(condition.right)}`;
}

function showRule(rule, actions = false) {
  const [label, mode] = ruleMode(rule);
  const id = escaped(rule.rule_id);
  const backtest = mode !== 'news' && !hasStreamIndicator(rule.condition) && rule.symbols.every(symbol => !symbol.startsWith('EVAL:'));
  return `<li class="list-item"><div class="item-text"><div class="item-title">${escaped(rule.name)}</div>
    <div class="item-meta">${escaped(rule.symbols.join(' · '))}</div><div class="item-subtext">${escaped(conditionLabel(rule.condition))}</div></div>
    <div class="item-actions"><span class="tag ${mode}">${label}</span>${actions ? `${backtest ? `<button type="button" class="button secondary" data-action="backtest" data-id="${id}">Backtest</button>` : ''}<button type="button" class="button quiet" data-action="delete" data-id="${id}" aria-label="Delete ${escaped(rule.name)}">Delete</button>` : ''}</div></li>`;
}

function showAlert(alert, details = false, names = new Map()) {
  const values = alert.values || {};
  const rule = names.get(alert.rule_id) || (state.rulesLoading || state.rulesError ? 'Rule ' + alert.rule_id.slice(0, 8) : 'Deleted rule');
  const summary = typeof values.title === 'string' ? values.title : typeof values.price === 'number' ? `Price ${values.price}` : '';
  return `<li class="list-item"><div class="item-text"><div class="item-title">${escaped(alert.symbol)} <span class="item-meta">· ${escaped(rule)}</span></div>
    <div class="item-meta">${escaped(timeLabel(alert.triggered_at))}</div>${summary ? `<div class="item-subtext">${escaped(summary)}</div>` : ''}
    ${details ? `<details class="details" data-alert="${escaped(alert.alert_id)}"><summary>Alert details</summary><div>Detected ${escaped(timeLabel(alert.detected_at))}</div><pre>${escaped(JSON.stringify(values, null, 2))}</pre></details>` : ''}</div></li>`;
}

function empty(title, body, action = '') {
  return `<div class="empty"><strong>${escaped(title)}</strong><p>${escaped(body)}</p>${action}</div>`;
}

function collection(rows, error, loading, message, retry) {
  if (loading) return '<div class="loading">Loading…</div>';
  if (error) return empty('Could not load data', error, `<button type="button" class="button secondary" data-action="${retry}">Try again</button>`);
  return rows.length ? `<ul class="list">${rows.join('')}</ul>` : message;
}

function drawPage() {
  const title = routeInfo[state.page];
  $('page-title').textContent = title[0];
  $('page-description').textContent = title[1];
  for (const link of document.querySelectorAll('[data-nav]')) {
    if (link.dataset.nav === state.page) link.setAttribute('aria-current', 'page');
    else link.removeAttribute('aria-current');
  }
  if (state.page === 'overview') {
    $('content').innerHTML = '<div id="overview-content"></div>';
  } else {
    const history = state.page === 'history';
    $('content').innerHTML = `<section class="panel" aria-label="${history ? 'Alert history' : 'Active rules'}"><div class="panel-header">
      <h2 id="result-count"></h2><div class="filters"><input id="search" type="search" placeholder="${history ? 'Search alerts' : 'Search by rule or symbol'}" aria-label="${history ? 'Search alerts' : 'Search by rule or symbol'}">
      ${history ? '<select id="period" aria-label="Alert period"><option value="1">Last 24 hours</option><option value="7">Last 7 days</option><option value="30">Last 30 days</option></select>' : '<select id="type-filter" aria-label="Rule type"><option value="all">All types</option><option value="live">Stream</option><option value="daily">Daily</option><option value="news">News</option></select>'}</div></div><div id="results"></div></section>`;
    $('search').value = state.query;
    if (history) $('period').value = state.days;
    else $('type-filter').value = state.type;
  }
  renderContent();
}

function renderContent() {
  const names = new Map(state.rules.map(rule => [rule.rule_id, rule.name]));
  const offer = '<button type="button" class="button secondary" data-action="create">Create a rule</button>';
  $('content').setAttribute('aria-busy', String(state.page === 'rules' ? state.rulesLoading : state.page === 'history' ? state.alertsLoading : state.rulesLoading || state.alertsLoading));
  if (state.page === 'overview') {
    const instruments = new Set(state.rules.flatMap(rule => rule.symbols)).size;
    const stat = [state.rulesLoading || state.rulesError ? '—' : state.rules.length, state.rulesLoading || state.rulesError ? '—' : instruments, state.alertsLoading || state.alertsError ? '—' : state.alerts.length];
    const rules = collection(state.rules.slice(0, 4).map(rule => showRule(rule)), state.rulesError, state.rulesLoading, empty('No rules yet', 'Create a rule to watch a price, indicator, or company event.', offer), 'reload-rules');
    const alerts = collection(state.alerts.slice(0, 4).map(alert => showAlert(alert, false, names)), state.alertsError, state.alertsLoading, empty('No alerts in this period', 'Alerts appear here when a rule fires.'), 'reload-alerts');
    $('overview-content').innerHTML = `<div class="stats">
      <div class="metric"><span>Active rules</span><strong>${stat[0]}</strong></div><div class="metric"><span>Watched symbols</span><strong>${stat[1]}</strong></div>
      <div class="metric"><span>Alerts · ${state.days === 1 ? '24 hours' : `${state.days} days`}</span><strong>${stat[2]}</strong></div></div>
      <div class="overview-grid"><section class="panel"><div class="panel-header"><h2>Your rules</h2><a class="text-link" href="#rules">View all →</a></div>${rules}</section>
      <section class="panel"><div class="panel-header"><h2>Recent alerts</h2><a class="text-link" href="#history">View history →</a></div>${alerts}</section></div>`;
    return;
  }
  const query = state.query.toLowerCase().trim();
  const history = state.page === 'history';
  const entries = history
    ? state.alerts.filter(alert => `${alert.symbol} ${names.get(alert.rule_id) || ''} ${alert.values?.title || ''}`.toLowerCase().includes(query))
    : state.rules.filter(rule => (state.type === 'all' || ruleMode(rule)[1] === state.type) && `${rule.name} ${rule.symbols.join(' ')}`.toLowerCase().includes(query));
  const openAlerts = new Set([...$('results').querySelectorAll('details[open]')].map(node => node.dataset.alert));
  const rows = entries.slice(0, state.limit).map(item => history ? showAlert(item, true, names) : showRule(item, true));
  const noMatch = query || (!history && state.type !== 'all');
  const message = noMatch ? empty('No matches', 'Try a different search or filter.') : history ? empty('No alerts in this period', 'Try a wider period or wait for a rule to fire.') : empty('No rules yet', 'Start watching a symbol by creating your first rule.', offer);
  const failed = history ? state.alertsError : state.rulesError;
  const loading = history ? state.alertsLoading : state.rulesLoading;
  const noun = history ? 'alert' : 'rule';
  $('result-count').textContent = failed || loading ? (history ? 'Alerts' : 'Rules') : `${entries.length} ${noun}${entries.length === 1 ? '' : 's'}`;
  $('results').innerHTML = collection(rows, failed, loading, message, history ? 'reload-alerts' : 'reload-rules') +
    (!failed && !loading && entries.length > state.limit ? `<div class="list-item"><button type="button" class="button secondary" data-action="more">Show more ${noun}s</button></div>` : '');
  for (const details of $('results').querySelectorAll('details')) details.open = openAlerts.has(details.dataset.alert);
}

function currentPage() {
  const fragment = location.hash.slice(1);
  return Object.hasOwn(routeInfo, fragment) ? fragment : 'overview';
}

function route() {
  state.page = currentPage();
  state.limit = pageSize;
  state.query = '';
  state.type = 'all';
  showMessage($('notice'), '');
  drawPage();
  if (state.page === 'history') void loadAlerts();
  if (state.page === 'rules') void loadRules();
}

function operatorOptions() {
  return Object.entries(operators).map(([key, label]) => `<option value="${key}">${label}</option>`).join('');
}

function thresholdFields() {
  return `<div class="form-grid"><div class="form-row"><label for="rule-op">Condition</label><select id="rule-op">${operatorOptions()}</select></div>
    <div class="form-row"><label for="rule-threshold">Threshold</label><input id="rule-threshold" type="number" step="any" required placeholder="Enter a value"></div></div>`;
}

function renderConditionFields() {
  const type = $('rule-type').value;
  const fields = {
    price: thresholdFields(),
    indicator: `<div class="form-grid"><div class="form-row"><label for="indicator-name">Indicator</label><select id="indicator-name">${Object.entries(indicatorNames).map(([id, label]) => `<option value="${id}">${label}</option>`).join('')}</select></div>
      <div class="form-row"><label for="indicator-interval">Interval</label><select id="indicator-interval"><option value="1min">1 minute</option><option value="5min">5 minutes</option><option value="1h">1 hour</option><option value="1day">1 day</option></select></div></div>
      <div class="form-grid"><div class="form-row" id="indicator-period-row"><label for="indicator-period">Period (optional)</label><input id="indicator-period" type="number" min="1" step="1" inputmode="numeric" placeholder="Provider default"></div>
      <div class="form-row" id="indicator-output-row" hidden><label for="indicator-output">Output</label><select id="indicator-output"></select></div></div>${thresholdFields()}`,
    fundamental: `<div class="form-row"><label for="fundamental-path">Field path</label><input id="fundamental-path" maxlength="256" required placeholder="statistics.valuations_metrics.trailing_pe"></div>${thresholdFields()}`,
    news: '<div class="form-row"><label for="news-lookback">Include recent news</label><select id="news-lookback"><option value="0">New releases only</option><option value="24">Last 24 hours</option><option value="72">Last 3 days</option><option value="168">Last 7 days</option></select></div>',
    advanced: '<div class="form-row"><label for="condition-json">Condition JSON</label><textarea id="condition-json" rows="7" required spellcheck="false" placeholder=\'{"left":{"price":{}},"op":"gt","right":{"value":100}}\'></textarea><small>Use all, any, or a comparison. <a href="/openapi.yaml" target="_blank" rel="noopener noreferrer">Open API schema</a></small></div>',
  };
  $('condition-fields').className = 'form-stack';
  $('condition-fields').innerHTML = fields[type];
  if (type === 'indicator') updateIndicatorFields();
  if (type === 'fundamental') $('rule-op').value = 'gt';
  updatePreview();
}

function updateIndicatorFields() {
  const name = $('indicator-name').value;
  const outputs = {macd: ['macd', 'macd_signal', 'macd_hist'], bbands: ['upper_band', 'middle_band', 'lower_band']};
  $('indicator-period-row').hidden = name === 'macd';
  $('indicator-output-row').hidden = !outputs[name];
  $('indicator-output').innerHTML = (outputs[name] || []).map(output => `<option value="${output}">${output.replaceAll('_', ' ')}</option>`).join('');
}

function readCondition() {
  const type = $('rule-type').value;
  if (type === 'advanced') {
    const condition = JSON.parse($('condition-json').value);
    if (!condition || typeof condition !== 'object' || Array.isArray(condition)) throw new Error('Enter a JSON condition object.');
    return condition;
  }
  if (type === 'news') {
    const hours = Number($('news-lookback').value);
    return {news: hours ? {lookback_hours: hours} : {}};
  }
  let left = {price: {}};
  if (type === 'indicator') {
    const name = $('indicator-name').value;
    const indicator = {name, interval: $('indicator-interval').value};
    if (name !== 'macd' && $('indicator-period').value) indicator.time_period = $('indicator-period').valueAsNumber;
    if ($('indicator-output').value) indicator.field = $('indicator-output').value;
    left = {indicator};
  } else if (type === 'fundamental') {
    left = {field: $('fundamental-path').value.trim()};
  }
  return {left, op: $('rule-op').value, right: {value: $('rule-threshold').valueAsNumber}};
}

function updatePreview() {
  const preview = $('condition-preview');
  try {
    preview.textContent = conditionLabel(readCondition()).replaceAll('NaN', '…');
    preview.hidden = false;
  } catch {
    preview.hidden = true;
  }
}

function openRule() {
  $('rule-form').reset();
  showMessage($('rule-error'), '');
  renderConditionFields();
  $('rule-dialog').showModal();
  $('rule-name').focus();
}

$('rule-form').addEventListener('submit', async event => {
  event.preventDefault();
  showMessage($('rule-error'), '');
  // Inactive indicator fields can retain old values while hidden.
  const fields = [...event.currentTarget.querySelectorAll('input, textarea, select')].filter(field => !field.closest('[hidden]'));
  for (const field of fields) if (!field.reportValidity()) return;
  const button = $('save-rule');
  const version = state.scopeVersion;
  button.disabled = true;
  try {
    const name = $('rule-name').value.trim();
    const symbols = [...new Set($('rule-symbols').value.split(/[\s,]+/).filter(Boolean).map(symbol => symbol.toUpperCase()))];
    if (!name || symbols.length === 0) throw new Error('Enter a name and at least one symbol.');
    let condition;
    try { condition = readCondition(); } catch { throw new Error('Enter a valid JSON condition object.'); }
    await request('/rules', {method: 'POST', body: JSON.stringify({name, symbols, condition})});
    if (version !== state.scopeVersion) return;
    $('rule-dialog').close();
    if (state.page === 'history') location.hash = 'rules';
    else showMessage($('notice'), `Rule created · ${name}`);
    void loadRules();
    void loadAlerts();
  } catch (error) {
    showMessage($('rule-error'), error.message, true);
  } finally { button.disabled = false; }
});

$('rule-type').addEventListener('change', renderConditionFields);
$('condition-fields').addEventListener('input', event => {
  if (event.target.id === 'indicator-name') updateIndicatorFields();
  updatePreview();
});
function closeWorkspace(restoreFocus = false) {
  $('workspace-menu').hidden = true;
  $('open-workspace').setAttribute('aria-expanded', 'false');
  if (restoreFocus) $('open-workspace').focus();
}

function chooseWorkspace(id) {
  closeWorkspace(true);
  if (id !== state.scope) switchWorkspace(id);
}

$('open-workspace').addEventListener('click', () => {
  if (!$('workspace-menu').hidden) {
    closeWorkspace();
    return;
  }
  $('workspace-id').value = state.scope;
  showMessage($('workspace-error'), '');
  $('recent-workspaces').innerHTML = state.recentWorkspaces.map((id, index) =>
    `<li><button type="button" class="button quiet" data-workspace-index="${index}"${id === state.scope ? ' aria-current="true"' : ''}><span>${escaped(id)}</span>${id === state.scope ? '<span aria-hidden="true">✓</span>' : ''}</button></li>`).join('');
  $('workspace-menu').hidden = false;
  $('open-workspace').setAttribute('aria-expanded', 'true');
});
$('recent-workspaces').addEventListener('click', event => {
  const choice = event.target.closest('[data-workspace-index]');
  if (choice) chooseWorkspace(state.recentWorkspaces[Number(choice.dataset.workspaceIndex)]);
});
document.addEventListener('click', event => {
  if (!$('workspace-menu').hidden && !$('workspace-picker').contains(event.target)) closeWorkspace();
});
document.addEventListener('focusin', event => {
  if (!$('workspace-menu').hidden && !$('workspace-picker').contains(event.target)) closeWorkspace();
});
document.addEventListener('keydown', event => {
  if (event.key !== 'Escape' || $('workspace-menu').hidden) return;
  event.preventDefault();
  closeWorkspace(true);
});
$('workspace-form').addEventListener('submit', event => {
  event.preventDefault();
  const id = $('workspace-id').value.trim();
  if (!validWorkspace(id)) {
    showMessage($('workspace-error'), 'Enter a valid workspace ID (1–160 bytes, without slashes or control characters).', true);
    return;
  }
  chooseWorkspace(id);
});

$('delete-form').addEventListener('submit', async event => {
  event.preventDefault();
  const current = state.pending;
  if (!current) return;
  const version = state.scopeVersion;
  const button = $('delete-button');
  button.disabled = true;
  showMessage($('delete-error'), '');
  try {
    await request('/rules/' + encodeURIComponent(current.rule_id), {method: 'DELETE'});
    if (version !== state.scopeVersion) return;
    $('delete-dialog').close();
    showMessage($('notice'), `Rule deleted · ${current.name}`);
    void loadRules();
  } catch (error) {
    if (version === state.scopeVersion) showMessage($('delete-error'), error.message, true);
  } finally { button.disabled = false; }
});

$('backtest-form').addEventListener('submit', async event => {
  event.preventDefault();
  const current = state.pending;
  if (!current) return;
  const button = $('backtest-button');
  button.disabled = true;
  $('backtest-result').textContent = 'Running backtest…';
  try {
    const days = $('backtest-days').valueAsNumber;
    const result = await request(`/rules/${encodeURIComponent(current.rule_id)}/backtest?days=${days}`);
    if (state.pending !== current) return;
    const alerts = [...result.alerts].reverse();
    $('backtest-result').innerHTML = alerts.length ? `<strong>${alerts.length} ${alerts.length === 1 ? 'firing' : 'firings'}</strong><ul class="list">${alerts.map(alert => `<li class="list-item"><strong>${escaped(alert.symbol)}</strong><span>${escaped(alert.triggered_at)}</span></li>`).join('')}</ul>` : '<p>No firings in this window.</p>';
  } catch (error) {
    if (state.pending === current) $('backtest-result').textContent = error.message;
  } finally { button.disabled = false; }
});

$('content').addEventListener('input', event => {
  if (event.target.id !== 'search') return;
  state.query = event.target.value;
  state.limit = pageSize;
  renderContent();
});
$('content').addEventListener('change', event => {
  if (event.target.id === 'type-filter') {
    state.type = event.target.value;
    state.limit = pageSize;
    renderContent();
  }
  if (event.target.id === 'period') {
    state.days = Number(event.target.value);
    state.alerts = [];
    state.alertsLoading = true;
    state.limit = pageSize;
    renderContent();
    void loadAlerts();
  }
});
document.addEventListener('click', event => {
  const button = event.target.closest('button');
  if (!button) return;
  if (button.dataset.close) $(button.dataset.close).close();
  switch (button.dataset.action) {
    case 'create': openRule(); break;
    case 'more': state.limit += pageSize; renderContent(); break;
    case 'reload-rules': void loadRules(); break;
    case 'reload-alerts': void loadAlerts(); break;
    case 'delete':
    case 'backtest': {
      const rule = state.rules.find(item => item.rule_id === button.dataset.id);
      if (!rule) break;
      state.pending = rule;
      if (button.dataset.action === 'delete') {
        $('delete-summary').textContent = `Delete “${rule.name}”? Existing alerts remain in history.`;
        showMessage($('delete-error'), '');
        $('delete-dialog').showModal();
      } else {
        $('backtest-title').textContent = rule.name;
        $('backtest-days').value = 30;
        $('backtest-result').textContent = '';
        $('backtest-dialog').showModal();
      }
      break;
    }
  }
});

window.addEventListener('hashchange', route);
document.addEventListener('visibilitychange', () => {
  if (document.hidden) disconnect();
  else {
    connect();
    void loadRules();
    void loadAlerts();
  }
});
setInterval(() => { if (!document.hidden) void loadAlerts(); }, 30000);
state.page = currentPage();
switchWorkspace(state.scope);
