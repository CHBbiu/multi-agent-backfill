'use strict';

const byId = id => document.getElementById(id);
const labels = {
  success: '采集成功', empty: '数据为空', failed: '采集失败',
  pending: '尚未生成', review: '待核实',
};
const jobLabels = {
  QUEUED: ['排队中', 'pending'], RUNNING: ['执行中', 'pending'], VERIFYING: ['核验中', 'pending'],
  AGENT_CHECKING: ['检查原采集程序', 'pending'], AGENT_BLOCKED: ['未执行', 'review'],
  AGENT_QUEUED: ['等待来源电脑接单', 'pending'], AGENT_RUNNING: ['来源 Agent 已接单', 'pending'],
  AUTO_HELD: ['自动派单处理中', 'pending'], AUTO_DONE: ['当前步骤已结束', 'pending'],
  AUTO_EXPIRED: ['等待手动指令', 'review'],
  AGENT_VERIFYING: ['核验中', 'pending'], AGENT_REVIEW: ['待核验', 'review'],
  AGENT_TRACKING: ['仅跟踪原单', 'review'],
  FILLED: ['已补齐', 'success'], EMPTY: ['确认无数据', 'empty'], FAILED: ['执行失败', 'failed'],
  NEEDS_REVIEW: ['待核验', 'review'], AVAILABLE: ['数据已存在', 'success'],
};
const formatter = new Intl.NumberFormat('zh-CN');
const beijing = new Intl.DateTimeFormat('sv-SE', {
  timeZone: 'Asia/Shanghai', year: 'numeric', month: '2-digit', day: '2-digit',
  hour: '2-digit', minute: '2-digit', second: '2-digit', hourCycle: 'h23',
});
const pageSize = 18;
let data = null;
let currentStatus = '';
let currentPage = 1;
let requestNumber = 0;
const expanded = new Set();

function node(tag, cls, value) {
  const el = document.createElement(tag);
  if (cls) el.className = cls;
  if (value != null) el.textContent = value;
  return el;
}

function badge(label, cls) {
  return node('span', `badge ${cls}`, label);
}

function friendlySource(source, label) {
  return /^rpa_[A-Z]$/.test(source) ? `${source.slice(-1)} 电脑` : source === 'api' ? '接口数据' : label;
}

function readableLedgerReason(row) {
  if (row.status === 'empty') return '平台确认无数据';
  if (row.partial) return '有部分数据需要复核';
  if (row.status === 'pending') return '还在等待生成数据';
  const reason = row.reason || '';
  if (/login|sessionkey|登录|授权/i.test(reason)) return '需要检查平台登录状态';
  if (/timeout|proxyerror|超时/i.test(reason)) return '采集连接暂时异常';
  if (row.status === 'failed') return '采集未完成';
  if (row.status === 'review') return '当前数据状态还需核对';
  return '—';
}

function showError(element, message) {
  element.hidden = !message;
  element.textContent = message || '';
}

async function api(path, options) {
  const response = await fetch(path, { cache: 'no-store', ...options });
  const payload = await response.json();
  if (!response.ok) {
    throw Object.assign(new Error(typeof payload.detail === 'string' ? payload.detail : '请求失败，请检查输入后重试'),
      {status: response.status});
  }
  return payload;
}

function setHealth(worker) {
  const ready = worker.online && ['READY', 'BUSY'].includes(worker.stage);
  const stages = {
    READY: 'H 机 Agent 在线', BUSY: 'H 机执行中', PRECHECK: 'H 机预检中',
    UNCONFIGURED: 'H 机接单未配置', OFFLINE: 'H 机接单离线',
    TAILNET_UNCONFIGURED: 'H 机 Tailscale 待接入',
  };
  byId('health').className = `health ${ready ? 'online' : 'warning'}`;
  byId('health-text').textContent = stages[worker.stage] || 'H 机待检查';
}

function countStates(rows) {
  const counts = Object.fromEntries(Object.keys(labels).map(key => [key, 0]));
  for (const row of rows) counts[row.status]++;
  return counts;
}

function renderCards(rows) {
  const counts = countStates(rows);
  byId('cards').replaceChildren(...Object.entries(labels).map(([status, label]) => {
    const button = node('button', `status-card ${status}`);
    button.type = 'button';
    button.setAttribute('aria-pressed', currentStatus === status);
    const heading = node('div', 'card-label');
    heading.append(node('i', 'indicator'), document.createTextNode(label));
    button.append(heading, node('div', 'card-number', formatter.format(counts[status])));
    button.addEventListener('click', () => {
      currentStatus = currentStatus === status ? '' : status;
      updateFilters();
      byId('cards').querySelector(`.${status}`).focus();
    });
    return button;
  }));
}

function recordTable(headings, rows, wrapClass = 'details-wrap') {
  const wrap = node('div', wrapClass);
  const table = node('table', 'record-table');
  const head = table.createTHead().insertRow();
  for (const heading of headings) {
    const cell = node('th', '', heading);
    cell.scope = 'col';
    head.append(cell);
  }
  const body = table.createTBody();
  for (const values of rows) {
    const tr = body.insertRow();
    for (const value of values) {
      const cell = tr.insertCell();
      if (value instanceof HTMLElement) cell.append(value);
      else cell.textContent = value ?? '—';
    }
  }
  wrap.append(table);
  return wrap;
}

function labelled(text, more) {
  const block = node('div', '', text);
  if (more) block.append(node('small', '', more));
  return block;
}

function renderDetails(group) {
  const wrapper = node('details', 'table-group');
  wrapper.open = expanded.has(group.key);
  const summary = node('summary');
  const left = node('span', 'table-label');
  const label = node('span');
  const qualified = group.databases.length === 1 && group.table.startsWith(`${group.databases[0]}.`);
  const displayTable = qualified ? group.table.slice(group.databases[0].length + 1) : group.table;
  label.append(node('span', 'table-name', displayTable));
  const databases = group.databases.join(' · ');
  const databaseLabel = group.databases.length > 1 ? `同名表候选库　${databases}` : databases;
  label.append(node('span', 'database-names', databaseLabel || '库名待核实'));
  left.append(node('i', 'arrow'), label);
  const counts = node('div', 'badges');
  for (const [key, n] of Object.entries(countStates(group.rows))) {
    if (n) counts.append(badge(`${labels[key]} ${formatter.format(n)}`, key));
  }
  const actions = node('div', 'table-actions');
  const tableBackfill = node('button', 'secondary', '数据回补');
  tableBackfill.type = 'button';
  tableBackfill.addEventListener('click', event => {
    event.preventDefault();
    event.stopPropagation();
    openBackfill({source_type: group.source, table_name: group.table});
  });
  actions.append(counts, tableBackfill);
  summary.append(left, actions);
  wrapper.append(summary);

  function addRows() {
    if (wrapper.children.length > 1) return;
    const details = group.rows.map(row => {
      const status = node('div');
      status.append(badge(labels[row.status], row.status));
      if (row.partial) status.append(node('small', '', '数据不完整'));
      const action = node('div', 'action-text');
      if (row.backfill?.enabled) {
        const button = node('button', 'primary', '回补');
        button.type = 'button';
        button.addEventListener('click', () => openBackfill(row));
        action.append(button);
      } else if (row.backfill?.reason) {
        action.append(node('small', '', row.backfill.reason));
      }
      const reason = node('div', '', readableLedgerReason(row));
      const time = node('div', '', row.reported_at?.replace('T', ' ').slice(0, 19) || '—');
      return [labelled(row.account_name || '未区分账号', row.account_id == null ? '' : `ID ${row.account_id}`),
        labelled(row.job_name || row.job_code, row.job_name ? row.job_code : ''), status,
        row.rows_count == null ? '—' : formatter.format(row.rows_count), time, reason, action];
    });
    const table = recordTable(['账号', '采集任务', '状态', '入库行数', '上报时间', '原因', '回补'], details);
    for (const row of table.querySelectorAll('tbody tr')) {
      row.cells[4].className = 'when';
      row.cells[5].className = 'reason';
    }
    wrapper.append(table);
  }

  if (wrapper.open) addRows();
  wrapper.addEventListener('toggle', () => {
    if (wrapper.open) {
      expanded.add(group.key);
      addRows();
    } else {
      expanded.delete(group.key);
    }
  });
  return wrapper;
}

function applyFilters() {
  if (!data) return;
  const tableTerm = byId('search-table').value.trim().toLowerCase();
  const accountTerm = byId('search-account').value.trim().toLowerCase();
  const source = byId('source').value;
  const scoped = data.rows.filter(row => {
    return (!source || row.source_type === source) &&
      (!tableTerm || [row.table_name, ...row.databases].join(' ').toLowerCase().includes(tableTerm)) &&
      (!accountTerm || [row.account_name, row.account_id].join(' ').toLowerCase().includes(accountTerm));
  });
  renderCards(scoped);
  const selected = currentStatus ? scoped.filter(row => row.status === currentStatus) : scoped;
  const grouped = new Map();
  for (const row of selected) {
    const key = `${row.source_type}/${row.table_name}`;
    if (!grouped.has(key)) grouped.set(key, {key, source: row.source_type, table: row.table_name, databases: row.databases, rows: []});
    grouped.get(key).rows.push(row);
  }
  const groups = [...grouped.values()].sort((a, b) => a.key.localeCompare(b.key));
  const pages = Math.ceil(groups.length / pageSize);
  currentPage = Math.min(currentPage, pages || 1);
  const currentGroups = groups.slice((currentPage - 1) * pageSize, currentPage * pageSize);
  const sourceLabels = new Map(data.sources.map(item => [item.id, item.label]));
  const sections = new Map();
  for (const group of currentGroups) {
    if (!sections.has(group.source)) {
      const sourceBlock = node('section', 'source-group');
      const header = node('h3', 'source-title', friendlySource(group.source, sourceLabels.get(group.source) || group.source));
      const tableCount = groups.filter(item => item.source === group.source).length;
      header.append(node('small', '', `${tableCount} 张表`));
      sourceBlock.append(header);
      sections.set(group.source, sourceBlock);
    }
    sections.get(group.source).append(renderDetails(group));
  }

  byId('groups').replaceChildren(...(sections.size ? sections.values() : [node('p', 'empty-state', '所选期间和筛选条件下没有台账记录')]));
  byId('summary').textContent = `${formatter.format(groups.length)} 组来源与库表 · ${formatter.format(selected.length)} 条任务记录`;
  byId('clear-state').hidden = !currentStatus;
  byId('paging').hidden = pages <= 1;
  byId('page-text').textContent = `第 ${currentPage} / ${pages} 页`;
  byId('previous').disabled = currentPage <= 1;
  byId('next').disabled = currentPage >= pages;
}

function updateFilters() {
  currentPage = 1;
  applyFilters();
}

async function loadOverview(refresh = false) {
  const number = ++requestNumber;
  const kind = byId('kind').value;
  const period = byId('period').value;
  const params = new URLSearchParams({kind});
  if (period) params.set('period', period);
  if (refresh) params.set('refresh', 'true');
  byId('refresh').disabled = true;
  showError(byId('overview-error'));
  try {
    const snapshot = await api(`/api/status?${params}`);
    if (number !== requestNumber) return;
    data = snapshot;
    byId('period').value = snapshot.period;
    const sourceSelect = byId('source');
    const sourceValue = sourceSelect.value;
    const sources = snapshot.sources.map(item => new Option(friendlySource(item.id, item.label), item.id));
    sourceSelect.replaceChildren(new Option('全部来源', ''), ...sources);
    if (sources.some(option => option.value === sourceValue)) sourceSelect.value = sourceValue;
    setHealth(snapshot.worker);
    applyFilters();
    byId('last-update').textContent = `最近读取：${beijing.format(new Date(snapshot.as_of))}（北京时间）`;
  } catch (error) {
    if (number !== requestNumber) return;
    byId('summary').textContent = '台账读取失败';
    byId('groups').replaceChildren();
    byId('cards').replaceChildren();
    byId('paging').hidden = true;
    byId('clear-state').hidden = true;
    byId('last-update').textContent = '';
    data = null;
    showError(byId('overview-error'), error.message);
  } finally {
    if (number === requestNumber) byId('refresh').disabled = false;
  }
}

async function loadJobs() {
  if (byId('refresh-jobs').disabled) return;
  byId('refresh-jobs').disabled = true;
  showError(byId('jobs-error'));
  try {
    const jobs = await api('/api/backfills');
    if (!jobs.length) {
      byId('jobs-list').replaceChildren(node('p', 'empty-state', '暂无回补记录'));
      return;
    }
    const table = recordTable(['任务', '来源与原表', '业务日期', '账号', '回补进度', '入库行数', '提交时间', '说明'], jobs.map(job => {
      const [label, kind] = job.interrupted ? ['连接中断 · 待核验', 'review'] : (jobLabels[job.state] || ['待确认', 'review']);
      const identifier = node('div', 'job-id', job.id.slice(0, 8));
      identifier.title = job.id;
      let message = job.message;
      if (!job.interrupted && job.state === 'RUNNING') message = '来源电脑正在运行原采集程序。';
      if (!job.interrupted && job.state === 'VERIFYING') message = '正在核对原表和最新台账。';
      if (job.state === 'FAILED' && /退出码|stage=/i.test(message || '')) {
        message = '原采集程序未完成，请检查当日采集记录。';
      }
      return [identifier, labelled(friendlySource(job.source_type, job.source_type), job.table_name), job.period, job.account_name, badge(label, kind),
        job.verified_rows, beijing.format(new Date(`${job.created_at}Z`)), message];
    }), 'jobs-wrap');
    byId('jobs-list').replaceChildren(table);
  } catch (error) {
    showError(byId('jobs-error'), error.message);
  } finally {
    byId('refresh-jobs').disabled = false;
  }
}

function setTab(name) {
  for (const section of ['overview', 'jobs', 'repair-memory']) {
    const selected = section === name;
    byId(section).hidden = !selected;
    byId(section + '-tab').classList.toggle('selected', selected);
    byId(section + '-tab').setAttribute('aria-pressed', selected);
  }
  byId('health').hidden = name === 'repair-memory' || (name === 'jobs' && !data);
  window.scrollTo(0, 0);
  history.replaceState(null, '', location.pathname + location.search + (name === 'repair-memory' ? '#repair-memory' : ''));
  if (name === 'jobs') loadJobs();
  else if (name === 'repair-memory') loadRepairMemory();
  else loadOverview(true);
}

for (const button of document.querySelectorAll('nav .tab')) {
  button.addEventListener('click', () => setTab(button.getAttribute('aria-controls')));
}
byId('refresh').addEventListener('click', () => loadOverview(true));
byId('refresh-jobs').addEventListener('click', loadJobs);
byId('clear-state').addEventListener('click', () => {
  currentStatus = '';
  updateFilters();
});
byId('kind').addEventListener('change', () => {
  byId('period').type = byId('kind').value === 'day' ? 'date' : 'month';
  byId('period').value = '';
  currentPage = 1;
  loadOverview();
});
byId('period').addEventListener('change', () => {
  currentPage = 1;
  loadOverview();
});
byId('source').addEventListener('change', updateFilters);
for (const id of ['search-table', 'search-account']) byId(id).addEventListener('input', updateFilters);
for (const [id, step] of [['previous', -1], ['next', 1]]) {
  byId(id).addEventListener('click', () => {
    currentPage += step;
    applyFilters();
    byId('table-heading').scrollIntoView({block: 'nearest'});
  });
}
setInterval(() => {
  if (!byId('jobs').hidden && !document.hidden) loadJobs();
}, 8000);
if (location.hash !== '#repair-memory') loadOverview();
