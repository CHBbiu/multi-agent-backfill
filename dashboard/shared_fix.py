"""Bound repeated diagnosis of a confirmed shared defect. Never share outcomes."""
import json
import math
import re

COOLDOWN = 1800
WAIT = '同一程序的修复已被文件权限或受保护配置阻止，稍后独立复查'
BLOCKERS = {'repair_whitelist_blocked', 'preserved_config_drift', 'allowlist_mismatch'}


def _dict(raw):
    try:
        obj = json.loads(raw)
    except (TypeError, ValueError):
        return {}
    return obj if isinstance(obj, dict) else {}


def _scope(row):
    job = row.get('job_code')
    day = str(row.get('reported_at') or '')[:10]
    if not job or not re.fullmatch(r'\d{4}-\d\d-\d\d', day):
        return None
    # Only these verified collectors append the shop to their job codes.
    family = {'xhs_platform_after_sales_order_detail':'five_rpa.xhs_aftersale',
              'xhs_merchant_order_detail':'five_rpa.xhs_orders'}.get(row.get('table_name'))
    if (row.get('source_type') == 'rpa_I' and family
            and str(job) in {family+'.'+s for s in ('hexi','iry','kono','mve','wis')}):
        job = family
    return job, day


def _key(evidence):
    result = evidence.get('result') or {}
    if not isinstance(result, dict):
        return None
    proof = result.get('defect_evidence') or evidence.get('defect_evidence')
    if not isinstance(proof, dict):
        return None
    if not all(isinstance(proof.get(k), str) and proof[k].strip() for k in ('file','limitation','test')):
        return None
    path = proof['file'].strip().replace('\\','/').casefold()
    if '/' not in path or not path.endswith('.py'):
        return None
    limitation = ' '.join(proof['limitation'].casefold().split())
    if re.search(r'(删|delete).{0,100}(插|insert)', limitation):
        limitation = 'delete-insert'
    return path, limitation


def decision(db, gap, req, now):
    previous = req.get('previous') or {}
    if (req.get('phase') != 'repair' or req.get('source') != gap['source']
            or previous.get('confirmed_defect') is not True):
        return 0, ''
    key = _key(previous)
    scope = _scope(_dict(gap['payload']))
    if not key or not scope:
        return 0, ''
    rows = db.execute("""SELECT g.id,g.payload,h.phase,h.ended,h.evidence
        FROM gap g JOIN history h ON g.id=h.gap_id
        WHERE g.source=? AND g.tbl=? AND g.id<>? AND h.ended BETWEEN ? AND ?
        AND h.phase IN ('repair','execute') ORDER BY h.ended DESC,h.rowid DESC""",
        (gap['source'], gap['tbl'], gap['id'], now-86400, now))
    # The latest repair must still stand. Link a settled revision to its own
    # original diagnosis when the terminal receipt omitted the earlier proof.
    pending = {}
    seen = set()
    for item in rows:
        other = item['id']
        if other in seen or _scope(_dict(item['payload'])) != scope:
            continue
        ev = _dict(item['evidence'])
        r = ev.get('result')
        if not isinstance(r,dict) or str(ev.get('automatic_report_day') or scope[1]) != scope[1]:
            continue
        if other not in pending:
            if item['phase'] != 'repair':
                continue
            pending[other] = r, item['ended']
        proof = _key(ev)
        if not proof and not (r.get('defect_evidence') or ev.get('defect_evidence')):
            continue
        seen.add(other)
        if proof != key:
            continue
        result, ended = pending[other]
        revision = str(result.get('change_id') or '')
        if (result.get('terminal') is True and result.get('status') in ('completed','empty')
                and result.get('repair_used') is True and result.get('started') is True
                and not result.get('rolled_back') and not result.get('deployment_pending')
                and re.fullmatch('[a-fA-F0-9]{7,64}',revision)):
            return 0, (f'同程序另一单报告修复版本 {revision}。先核对实际生效版本、依赖和本单缺陷，'
                       '仍适用就复用，不重复改码。独立回补并核实本店本日，不能沿用别店的结果或次数。')
        code = result.get('reason_code')
        blocked = code in BLOCKERS or (code == 'write_mode_conflict' and
                  re.search('白名单|配置漂移|preserved_config_drift|受保护配置',str(result.get('reason'))))
        if (blocked and result.get('started') is False and result.get('status') in ('blocked','wait')
                and not any(result.get(k) for k in ('run_id','repair_used','change_id','deployment_pending'))):
            delay = math.ceil(ended + COOLDOWN - now)
            if delay > 0 and ('detail' not in gap.keys() or gap['detail'] != WAIT):
                return delay, WAIT
            return 0, ''
    return 0, ''

