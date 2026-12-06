const el = id => document.getElementById(id);
const taskPath = '/api/v1/tasks/1';
const searchPath = '/search/v1/tasks/1/products';
const pageSize = 10;
const views = {
  overview: ['运行概览', '查看 MySQL 到 Elasticsearch 的同步进度与数据一致性。'],
  catalog: ['商品检索', '查询 Elasticsearch 索引中的商品，查看同步后的字段。'],
  consistency: ['差异校验', '对照 MySQL 原始记录，检查、修复并复查索引差异。'],
  requests: ['接口记录', '查看本次页面连接与操作的结果。'],
};
const labels = {
  RUNNING: ['运行中', 'good'], STOPPED: ['已停止', 'warn'],
  INITIALIZING: ['正在初始化', 'warn'], STOPPING: ['正在停止', 'warn'], ERROR: ['同步异常', 'bad'],
};
const kinds = {MISSING_IN_ES: 'ES 缺少商品', VALUE_MISMATCH: '字段不一致', EXTRA_IN_ES: 'ES 残留商品'};
let token = '';
let task = null;
let reachable = false;
let busy = false;
let reading = false;
let searching = false;
let page = 1;
let keyword = '';
let pageCount = 0;
let checked = false;
let needsVerification = false;
let verified = false;
let diffs = [];
let auditError = '';
let toastTimer;

function setView() {
  const fragment = location.hash.slice(1);
  if (fragment === 'main-content') return;
  const page = Object.hasOwn(views, fragment) ? fragment : 'overview';
  const [title, description] = views[page];
  el('main-content').dataset.view = page;
  el('page-title').textContent = title;
  el('page-description').textContent = description;
  el('breadcrumb').textContent = title;
  el('search-title').textContent = page === 'catalog' ? '索引商品' : '商品检索';
  el('audit-title').textContent = page === 'consistency' ? '校验流程' : '差异校验';
  el('activity-title').textContent = page === 'requests' ? '请求列表' : '接口记录';
  document.title = title + ' · Synchron';
  for (const link of document.querySelectorAll('.nav-link')) {
    if (link.dataset.page === page) link.setAttribute('aria-current', 'page');
    else link.removeAttribute('aria-current');
  }
  window.scrollTo(0, 0);
}

function record(label, detail, {failed = false, requestId} = {}) {
  const row = document.createElement('li');
  const time = document.createElement('time');
  const operation = document.createElement('span');
  const status = document.createElement('span');
  const summary = document.createElement('span');
  const now = new Date();
  time.dateTime = now.toISOString();
  time.textContent = now.toLocaleTimeString('zh-CN', {hour12: false});
  operation.className = 'operation';
  operation.textContent = label;
  status.className = 'log-status';
  status.textContent = failed ? '有异常' : '成功';
  summary.className = 'request-detail';
  summary.textContent = detail;
  if (requestId) summary.title = 'Request ID ' + requestId;
  row.dataset.tone = failed ? 'bad' : 'good';
  row.append(time, operation, status, summary);
  const list = el('events');
  list.querySelector('.empty')?.remove();
  list.prepend(row);
  if (list.children.length > 6) list.lastElementChild.remove();
}

function toast(message) {
  const box = el('toast');
  box.textContent = message;
  box.hidden = false;
  clearTimeout(toastTimer);
  toastTimer = setTimeout(() => { box.hidden = true; }, 4300);
}

async function api(path, method = 'GET') {
  const response = await fetch(path, {method, headers: {Authorization: 'Bearer ' + token}});
  const requestId = response.headers.get('X-Request-Id');
  let body;
  try { body = await response.json(); } catch { body = null; }
  if (!response.ok || body?.code !== 1) {
    const error = new Error(body?.msg || '接口返回异常');
    error.requestId = requestId;
    throw error;
  }
  return {data: body.data, requestId};
}

function render() {
  const runtime = task?.runtime;
  const status = runtime?.status;
  const [label, tone] = labels[status] || [status || '等待连接', 'muted'];
  const displayStatus = reachable ? label : task ? '状态暂不可用' : '等待连接';
  for (const name of ['runtime', 'audit-runtime']) {
    el(name).textContent = displayStatus;
    el(name).dataset.tone = reachable ? tone : 'muted';
  }
  document.querySelector('.pipeline').dataset.runtime = reachable ? status || 'unknown' : 'unknown';
  el('connection').dataset.tone = reachable ? 'good' : token ? 'bad' : 'muted';
  el('connection').lastElementChild.textContent = reachable ? '网关已连接' : token ? '网关待确认' : '未连接网关';
  el('connect-label').textContent = token ? '更换令牌' : '连接网关';
  const definition = task?.definition;
  el('source').textContent = [definition?.database, definition?.tableName].filter(Boolean).join('.') || '等待读取源表';
  el('target').textContent = definition?.targetIndex || '等待读取索引';
  el('capture').textContent = displayStatus;
  el('file').textContent = runtime?.binlogFile || '—';
  el('position').textContent = runtime?.binlogPos ?? '—';
  el('initialized').textContent = runtime?.initialized === true ? '已完成' : runtime?.initialized === false ? '未完成' : '—';
  el('runtime-error').textContent = runtime?.lastError || '';
  el('runtime-error').hidden = !runtime?.lastError;
  const paused = reachable && status === 'STOPPED';
  const canAudit = paused && runtime?.initialized === true;
  const controlLocked = busy || reading;
  el('connect').disabled = busy || searching || reading;
  el('refresh').disabled = !token || busy || reading;
  el('start').disabled = !reachable || controlLocked || !['STOPPED', 'ERROR'].includes(status);
  el('stop').disabled = !reachable || controlLocked || !['RUNNING', 'INITIALIZING', 'ERROR'].includes(status);
  el('search').disabled = !token || searching;
  el('prev').disabled = !token || searching || page === 1;
  el('next').disabled = !token || searching || pageCount < pageSize || page >= 100;
  el('check').disabled = !canAudit || controlLocked;
  el('check').textContent = needsVerification ? '复查差异' : '检查差异';
  const canRepair = checked && diffs.some(diff => diff.repaired !== 1);
  el('repair').disabled = !canAudit || controlLocked || !canRepair;
  const preferPause = reachable && ['RUNNING', 'INITIALIZING'].includes(status);
  const emphasis = {connect: !reachable, stop: preferPause, start: !preferPause, check: !canRepair, repair: canRepair};
  for (const [name, primary] of Object.entries(emphasis)) {
    el(name).classList.toggle('primary', primary);
    el(name).classList.toggle('outline', !primary);
  }
  const step = !reachable ? null : !paused ? 'stop' : needsVerification ? 'verify' : !checked ? 'check' : canRepair ? 'repair' : null;
  const done = {stop: paused, check: checked || needsVerification, repair: needsVerification || verified, verify: verified};
  for (const [stage, completed] of Object.entries(done)) {
    const item = el('step-' + stage);
    item.classList.toggle('active', stage === step);
    item.classList.toggle('done', completed);
    if (stage === step) item.setAttribute('aria-current', 'step');
    else item.removeAttribute('aria-current');
  }
  if (!checked && !needsVerification && !auditError && !busy) {
    el('audit-message').textContent = !reachable ? '连接任务后查看检查条件。'
      : !paused ? '暂停采集，等状态变为「已停止」。'
      : !canAudit ? '先启动同步，等待全量初始化完成。'
      : '采集已停止，可以对照 MySQL 和 ES。';
  }
}

function clearAudit() {
  checked = false;
  needsVerification = false;
  verified = false;
  diffs = [];
  auditError = '';
  el('audit-count').textContent = '待检查';
  el('audit-count').removeAttribute('data-tone');
  el('audit-message').parentElement.removeAttribute('data-tone');
  el('diffs').hidden = true;
  el('diffs').replaceChildren();
}

async function refresh(log = false) {
  if (!token || busy || reading) return;
  reading = true;
  render();
  try {
    const result = await api(taskPath);
    if (result.data?.runtime?.status !== 'STOPPED') clearAudit();
    task = result.data;
    reachable = true;
    if (log) record('任务状态', task?.runtime?.status || '已读取', {requestId: result.requestId});
  } catch (error) {
    const wasReachable = reachable;
    reachable = false;
    if (log || wasReachable) {
      record('任务状态', error.message, {failed: true, requestId: error.requestId});
      toast(error.message);
    }
  } finally {
    reading = false;
    render();
  }
}

async function search(nextPage) {
  if (!token || searching) return;
  searching = true;
  render();
  const empty = el('search-empty');
  const placeholder = el('search-placeholder');
  const counter = el('search-count');
  const panel = el('search-form').closest('.panel');
  panel.setAttribute('aria-busy', 'true');
  counter.textContent = '查询中';
  counter.removeAttribute('data-tone');
  try {
    const params = new URLSearchParams({keyword, page: nextPage, size: pageSize});
    const {data, requestId} = await api(searchPath + '?' + params);
    if (!Array.isArray(data)) throw new Error('搜索返回的数据格式不正确');
    page = nextPage;
    pageCount = data.length;
    const body = el('products');
    body.replaceChildren();
    for (const product of data) {
      const tr = body.insertRow();
      const name = tr.insertCell();
      name.append(document.createTextNode(product.name ?? '—'));
      const id = document.createElement('small');
      id.textContent = '#' + (product.id ?? '—');
      name.append(id);
      const price = tr.insertCell();
      price.className = 'cell-price';
      price.textContent = product.price == null ? '—' : '¥' + product.price;
      const state = document.createElement('span');
      state.className = 'product-status';
      state.textContent = product.status ?? '—';
      tr.insertCell().append(state);
      tr.insertCell().textContent = (product.updated_at ?? product.updatedAt ?? '—').replace('T', ' ');
    }
    counter.textContent = data.length + ' 条 / 本页';
    el('page-number').textContent = '第 ' + page + ' 页';
    empty.textContent = '没有匹配商品。';
    placeholder.hidden = data.length > 0;
    placeholder.removeAttribute('data-tone');
    record('ES 搜索', '返回 ' + data.length + ' 条', {requestId});
  } catch (error) {
    pageCount = 0;
    el('products').replaceChildren();
    counter.textContent = '查询失败';
    counter.dataset.tone = 'bad';
    empty.textContent = error.message;
    placeholder.hidden = false;
    placeholder.dataset.tone = 'bad';
    record('ES 搜索', error.message, {failed: true, requestId: error.requestId});
  } finally {
    panel.removeAttribute('aria-busy');
    searching = false;
    render();
  }
}

async function operate(type) {
  if (busy || el(type).disabled) return;
  const name = {start: '启动同步', stop: '暂停采集', check: needsVerification ? '复查差异' : '检查差异', repair: '修复差异'}[type];
  busy = true;
  if (type === 'start' || type === 'stop') clearAudit();
  const checking = type === 'check' || type === 'repair';
  const message = el('audit-message');
  const counter = el('audit-count');
  if (checking) {
    auditError = '';
    message.textContent = name + '中，请稍候。';
    message.parentElement.removeAttribute('data-tone');
  }
  render();
  try {
    const {data, requestId} = await api(taskPath + '/' + type, 'POST');
    if (type === 'start' || type === 'stop') {
      task = {...task, runtime: data};
      record(name, labels[data?.status]?.[0] || data?.status || '已受理', {failed: data?.status === 'ERROR', requestId});
    } else if (type === 'check') {
      if (!Array.isArray(data)) throw new Error('检查返回的数据格式不正确');
      diffs = data;
      checked = true;
      verified = needsVerification && diffs.length === 0;
      needsVerification = false;
      const tone = diffs.length ? 'warn' : 'good';
      counter.textContent = diffs.length + ' 处差异';
      counter.dataset.tone = tone;
      message.textContent = diffs.length ? '查看下方差异，再按 MySQL 源数据修复。'
        : verified ? '复查通过，两侧数据一致。可以启动同步。' : '检查完成，两侧数据一致。';
      message.parentElement.dataset.tone = tone;
      const list = el('diffs');
      list.replaceChildren();
      list.hidden = diffs.length === 0;
      for (const difference of diffs) {
        const item = document.createElement('li');
        const kind = document.createElement('span');
        kind.className = 'diff-kind';
        kind.textContent = '#' + (difference.documentId ?? '—') + ' · ' + (kinds[difference.diffType] || difference.diffType || '差异');
        item.append(kind);
        if (difference.detail) item.append(document.createTextNode(difference.detail));
        list.append(item);
      }
      record(name, diffs.length + ' 处差异', {requestId});
    } else if (type === 'repair') {
      checked = false;
      needsVerification = true;
      verified = false;
      const results = '成功 ' + (data?.succeeded ?? '—') + '，失败 ' + (data?.failed ?? '—');
      counter.textContent = '待复查';
      counter.dataset.tone = 'warn';
      el('diffs').hidden = true;
      el('diffs').replaceChildren();
      message.textContent = results + '。请复查确认剩余差异。';
      message.parentElement.dataset.tone = data?.failed > 0 ? 'bad' : 'good';
      record(name, results, {failed: data?.failed > 0, requestId});
    }
  } catch (error) {
    if (checking) {
      checked = false;
      verified = false;
      auditError = error.message;
      el('diffs').hidden = true;
      el('diffs').replaceChildren();
      counter.textContent = '操作未确认';
      counter.dataset.tone = 'bad';
      message.textContent = auditError;
      message.parentElement.dataset.tone = 'bad';
    }
    record(name, error.message, {failed: true, requestId: error.requestId});
    toast(error.message);
  } finally {
    busy = false;
    render();
    refresh();
  }
}

el('connect').addEventListener('click', () => { el('token').value = ''; el('credentials').showModal(); });
el('cancel-connect').addEventListener('click', () => el('credentials').close());
el('connect-form').addEventListener('submit', async event => {
  event.preventDefault();
  token = el('token').value.trim();
  if (!token) return;
  el('credentials').close();
  el('token').value = '';
  task = null;
  reachable = false;
  clearAudit();
  page = 1;
  pageCount = 0;
  keyword = el('keyword').value.trim();
  el('products').replaceChildren();
  el('search-count').textContent = '待查询';
  el('search-count').removeAttribute('data-tone');
  el('page-number').textContent = '第 1 页';
  el('search-placeholder').hidden = false;
  el('search-placeholder').removeAttribute('data-tone');
  el('search-empty').textContent = '连接网关后查看索引商品。';
  await refresh(true);
  if (reachable) await search(1);
});
el('refresh').addEventListener('click', () => refresh(true));
el('search-form').addEventListener('submit', event => {
  event.preventDefault();
  keyword = el('keyword').value.trim();
  search(1);
});
el('prev').addEventListener('click', () => search(page - 1));
el('next').addEventListener('click', () => search(page + 1));
for (const type of ['start', 'stop', 'check']) el(type).addEventListener('click', () => operate(type));
el('repair').addEventListener('click', () => el('repair-dialog').showModal());
el('cancel-repair').addEventListener('click', () => el('repair-dialog').close());
el('repair-form').addEventListener('submit', event => {
  event.preventDefault();
  el('repair-dialog').close();
  operate('repair');
});
setInterval(() => { if (!document.hidden) refresh(); }, 3000);
window.addEventListener('hashchange', setView);
setView();
render();
