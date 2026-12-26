'use strict';

const loadRepairMemory = (() => {
  const stages = new Map([
    ['待验证', 'pending'], ['已验证', 'empty'], ['优质经验', 'success'],
    ['待优化', 'review'], ['已失效', 'failed'],
  ]);
  const metrics = [
    ['added', '新增经验'], ['lookups', '查询'], ['adopted', '实际采用'],
    ['success', '采用后成功'], ['recurrences', '复发'], ['optimized', '转待优化'],
  ];
  const sourceName = source => source === 'api' ? '主控本机 API' : friendlySource(source, source);
  const count = n => formatter.format(n);
  let cases = [];
  let stage = '';
  let visible = 0;
  const source = byId('memory-source');
  const level = byId('memory-level');
  const added = byId('memory-added');
  const search = byId('memory-search');

  function caseDetails(item) {
    const wrapper = node('details', 'table-group');
    const summary = node('summary');
    const title = node('span', 'table-label');
    const label = node('span', '', item.title);
    label.append(node('small', 'database-names', [sourceName(item.source), item.level, item.addedDay,
      item.table === item.title ? '' : item.table].filter(Boolean).join(' · ')));
    title.append(node('i', 'arrow'), label);
    const tags = node('span', 'badges');
    if (item.published === false) tags.append(badge('待发布', 'pending'));
    tags.append(badge(item.status, stages.get(item.status) || ''),
      badge(`采用 ${count(item.adopted)} · 成功 ${count(item.success)}`, ''),
      badge(`复发 ${count(item.recurrences)}`, item.recurrences ? 'failed' : ''));
    summary.append(title, tags);

    const info = node('dl');
    const add = (name, value) => info.append(node('dt', '', name), node('dd', '', value || '暂无记录'));
    if (item.advice) add('建议', item.advice);
    add('问题原因', item.cause);
    if (item.applicability) add('适用条件', item.applicability);
    if (item.steps.length) {
      const steps = node('ol');
      for (const step of item.steps) steps.append(node('li', '', step));
      const value = node('dd');
      value.append(steps);
      info.append(node('dt', '', '处理步骤'), value);
    }
    if (item.verification) add('核验结果', item.verification);
    const settled = item.failed == null ? 0 : item.failed + item.success;
    const rate = settled ? `${(100 * item.success / settled).toFixed(1)}%` : '暂无确认结果';
    const results = [`命中 ${count(item.lookups)} 次`];
    if (item.level === '专项') results.push(`跨机器采用 ${count(item.cross)} 次`);
    if (item.scheduled != null) results.push(`后续定时成功 ${count(item.scheduled)} 次`);
    add('累计效果', results.join(' · '));
    if (item.adopted && item.failed != null) {
      add('采用成功率', `${rate}（成功 ${count(item.success)} 次，失败 ${count(item.failed)} 次，未确认的 ${count(item.adopted - settled)} 次不计入）`);
    }
    add('最近验证', item.last_verified);
    add('案例编号', item.case_id);
    wrapper.append(summary, info);
    return wrapper;
  }

  function filter(append = false) {
    const term = search.value.trim().toLowerCase();
    const scoped = cases.filter(item => (!source.value || source.value === item.source)
      && (!level.value || level.value === item.level)
      && (!added.value || added.value === item.addedDay)
      && (!term || [item.title, item.table, item.case_id, item.cause, item.advice, item.applicability, ...item.steps]
        .join(' ').toLowerCase().includes(term)));
    for (const button of byId('memory-cards').children) {
      button.setAttribute('aria-pressed', button.value === stage);
      button.querySelector('.card-number').textContent = count(scoped.filter(item => item.status === button.value).length);
    }
    const matches = stage ? scoped.filter(item => item.status === stage) : scoped;
    const list = byId('memory-list');
    if (!append) {
      list.replaceChildren();
      visible = 0;
    }
    const page = matches.slice(visible, visible + 20);
    list.append(...page.map(caseDetails));
    visible += page.length;
    if (!visible) list.append(node('p', 'empty-state', '没有符合条件的修复经验'));
    byId('memory-more').hidden = visible >= matches.length;
    byId('memory-filter-count').textContent = `已显示 ${count(visible)} / ${count(matches.length)} 条 · 展开查看累计效果`;
  }

  function render(report) {
    const summary = report.summary;
    byId('memory-time').replaceChildren(`最近复盘 ${report.generated_at}`, node('span', '', '每天 23:30（北京时间）'));
    byId('memory-day').textContent = `${report.day} 当日结果`;
    byId('memory-totals').textContent = `累计 ${count(summary.total)} 条经验 · 待发布 ${count(summary.pending_publish)} 条 · 已跳过 ${count(summary.skipped)} 条`;
    byId('memory-stats').replaceChildren(...metrics.map(([key, name]) => {
      const group = node('div');
      group.append(node('span', '', name), node('strong', '', count(summary[key])));
      return group;
    }));
    const days = [...report.daily].sort((a, b) => b.day.localeCompare(a.day));
    byId('memory-trend').replaceChildren(days.length
      ? recordTable(['日期', ...metrics.map(([, name]) => name)],
        days.map(day => [day.day, ...metrics.map(([key]) => count(day[key]))]))
      : node('p', 'empty-state', '暂无历史复盘'));
    byId('memory-notes').replaceChildren(...report.notes.map(note => node('li', '', note)));
    cases = report.cases.sort((a, b) => (b.time || 0) - (a.time || 0));
    for (const item of cases) {
      item.addedDay = item.time ? beijing.format(new Date(item.time * 1000)).slice(0, 10) : '';
    }
    const previousDay = added.value;
    const dates = [...new Set(cases.map(item => item.addedDay).filter(Boolean))];
    added.replaceChildren(new Option('全部日期', ''), ...dates.map(day => new Option(day, day)));
    if (dates.includes(previousDay)) added.value = previousDay;
    const previous = source.value;
    const sources = [...new Set(cases.map(item => item.source))].sort();
    source.replaceChildren(new Option('全部来源', ''), ...sources.map(id => new Option(sourceName(id), id)));
    if (sources.includes(previous)) source.value = previous;
    filter();
  }

  async function load() {
    const button = byId('refresh-memory');
    if (button.disabled) return;
    button.disabled = true;
    showError(byId('memory-error'));
    try {
      render(await api('/api/repair-memory'));
      byId('memory-report').hidden = false;
    } catch (error) {
      byId('memory-report').hidden = true;
      byId('memory-time').textContent = '每天 23:30 复盘 · 北京时间';
      showError(byId('memory-error'), error.message);
    } finally {
      button.disabled = false;
    }
  }

  for (const [name, color] of stages) {
    const button = node('button', `status-card ${color}`);
    button.type = 'button';
    button.value = name;
    const heading = node('div', 'card-label');
    heading.append(node('i', 'indicator'), document.createTextNode(name));
    button.append(heading, node('div', 'card-number'));
    button.addEventListener('click', () => {
      stage = stage === name ? '' : name;
      filter();
    });
    byId('memory-cards').append(button);
  }
  source.addEventListener('change', () => filter());
  level.addEventListener('change', () => filter());
  added.addEventListener('change', () => filter());
  search.addEventListener('input', () => filter());
  byId('clear-memory').addEventListener('click', () => {
    stage = source.value = level.value = added.value = search.value = '';
    filter();
  });
  byId('more-memory').addEventListener('click', () => filter(true));
  byId('refresh-memory').addEventListener('click', load);
  return load;
})();
if (location.hash === '#repair-memory') setTab('repair-memory');
window.addEventListener('hashchange', () => {
  if (location.hash === '#repair-memory') setTab('repair-memory');
  else if (!byId('repair-memory').hidden) setTab('overview');
});
