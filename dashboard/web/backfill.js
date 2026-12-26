'use strict';

let backfillCatalog = null;
let openVersion = 0;
let scopeVersion = 0;
let backfillAction = null;

function readableError(error, fallback = '暂时无法处理，请稍后再试。') {
  const text = error?.message || '';
  return /[\u4e00-\u9fff]/.test(text) && text.length < 120 ? text : fallback;
}

function tablesForSource() {
  return (backfillCatalog?.tables || []).filter(item => item.source_type === byId('backfill-source').value);
}

function currentTable() {
  return tablesForSource().find(item => item.table_name === byId('backfill-table').value);
}

function currentAccount() {
  return byId('backfill-account').selectedOptions[0];
}

function action(label, payload) {
  backfillAction = payload ? {label, payload} : null;
  const button = byId('submit');
  button.textContent = label || '';
  button.hidden = !payload;
  button.disabled = !payload;
}

function statusText(title, description) {
  const result = byId('backfill-result');
  result.replaceChildren(node('p', 'result-title', title));
  if (description) result.append(node('p', '', description));
  result.hidden = false;
}

function resetBackfill() {
  scopeVersion++;
  action();
  showError(byId('confirm-error'));
  byId('backfill-result').hidden = true;
  return scopeVersion;
}

function chooseBackfillTable(initial) {
  const tables = tablesForSource();
  const select = byId('backfill-table');
  const labels = tables.map(table => table.name);
  select.replaceChildren(...tables.map(table => new Option(
    labels.filter(label => label === table.name).length > 1 ? `${table.name}（${table.table_name}）` : table.name,
    table.table_name)));
  const first = tables.find(table => table.table_name === initial) || tables.find(table => table.accounts.length) || tables[0];
  if (first) select.value = first.table_name;
}

function showAccounts(accounts, preferred) {
  const select = byId('backfill-account');
  const options = accounts.map(account => {
    const name = account.name || '采集账号';
    const option = new Option(account.status === 'failed' ? `${name}（采集失败）` : name, account.id);
    option.dataset.accountId = account.accountId;
    option.dataset.status = account.status;
    return option;
  });
  select.replaceChildren(...(options.length ? options : [new Option('暂无可选账号', '')]));
  if (options.some(option => option.value === String(preferred))) select.value = String(preferred);
  select.disabled = !options.length;
}

async function openBackfill(row = {}) {
  const opening = ++openVersion;
  const dialog = byId('confirm-dialog');
  backfillCatalog = null;
  resetBackfill();
  if (!dialog.open) dialog.showModal();
  for (const id of ['backfill-source', 'backfill-table', 'backfill-account']) byId(id).replaceChildren();
  statusText('正在读取可用数据…');
  try {
    const result = await api('/api/backfill/catalog');
    if (!dialog.open || opening !== openVersion) return;
    backfillCatalog = result;
    const sources = new Map(result.tables.map(table => [table.source_type, friendlySource(table.source_type, table.source_label)]));
    const source = byId('backfill-source');
    source.replaceChildren(...[...sources].map(([key, name]) => new Option(name, key)));
    source.value = row.source_type || byId('source').value || result.tables.find(table => table.agent_configured)?.source_type || sources.keys().next().value;
    byId('backfill-period').value = /^\d{4}-\d{2}-\d{2}$/.test(row.period || '') ? row.period :
      (data?.kind === 'day' ? data.period : result.period);
    chooseBackfillTable(row.table_name);
    await checkBackfillScope({reloadAccounts: true, preferred: row.account_id, ledgerId: row.id});
  } catch (error) {
    if (opening === openVersion) statusText('暂时无法读取数据', readableError(error));
  }
}

async function checkBackfillScope({reloadAccounts = false, preferred, ledgerId} = {}) {
  const run = resetBackfill();
  const table = currentTable();
  const period = byId('backfill-period').value;
  if (!table) return;
  if (!period) {
    statusText('请选择业务日期');
    showAccounts([]);
    return;
  }
  const scope = {source_type: table.source_type, table_name: table.table_name, period};
  if (reloadAccounts) {
    const account = preferred ?? currentAccount()?.dataset.accountId;
    showAccounts([]);
    if (table.agent_discovery) {
      statusText('正在查找这一天的采集账号…');
      try {
        const result = await api(`/api/backfill/native/scopes?${new URLSearchParams(scope)}`);
        if (run !== scopeVersion) return;
        const selected = ledgerId ?? result.scopes.find(record => String(record.account_id) === String(account))?.id;
        showAccounts(result.scopes.map(record => ({id: String(record.id), name: record.account_name,
          accountId: record.account_id, status: record.status})), selected);
      } catch (error) {
        if (run === scopeVersion) statusText('暂时无法读取账号', readableError(error));
        return;
      }
    }
  }
  const account = currentAccount();
  if (!table.agent_configured || !account?.value) {
    statusText('这份数据暂时无法从看板回补', table.pending_reason ||
      '所选日期没有可核对的采集账号，请确认业务日期。');
    return;
  }
  const recheck = account.dataset.status === 'empty';
  statusText(recheck ? '上次采集确认无数据' : '由来源电脑处理回补',
    '提交后会自动检查原采集程序，执行后核对原表和采集状态。');
  action(recheck ? '重新采集' : '开始回补', {...scope, ledger_id: account.value,
    recheck_empty: recheck, request_id: crypto.randomUUID().replaceAll('-', '')});
}

async function runBackfillAction(event) {
  event.preventDefault();
  if (!backfillAction) return;
  const {label, payload} = backfillAction;
  const run = scopeVersion;
  backfillAction = null;
  byId('submit').disabled = true;
  showError(byId('confirm-error'));
  try {
    await api('/api/backfill/requests', {method: 'POST', headers: {'Content-Type': 'application/json'},
      body: JSON.stringify(payload)});
    if (run !== scopeVersion) return;
    byId('confirm-dialog').close();
    setTab('jobs');
  } catch (error) {
    if (run !== scopeVersion) return;
    showError(byId('confirm-error'), readableError(error));
    action(label, payload);
  }
}

byId('open-backfill').addEventListener('click', () => openBackfill());
byId('confirm-form').addEventListener('submit', runBackfillAction);
byId('cancel').addEventListener('click', () => byId('confirm-dialog').close());
byId('confirm-dialog').addEventListener('close', () => {
  if (byId('confirm-dialog').open) return;
  openVersion++;
  resetBackfill();
});
byId('backfill-source').addEventListener('change', () => {
  chooseBackfillTable();
  checkBackfillScope({reloadAccounts: true});
});
byId('backfill-table').addEventListener('change', () => checkBackfillScope({reloadAccounts: true}));
byId('backfill-period').addEventListener('change', () => {
  const preferred = currentAccount()?.dataset.accountId;
  checkBackfillScope({reloadAccounts: true, preferred});
});
byId('backfill-account').addEventListener('change', () => checkBackfillScope());
