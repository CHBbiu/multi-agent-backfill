"""Read-only reconstruction of code fixes from the controller's accepted receipts.

Use history IDs, never machine-generated prose, as case identifiers.  Only a
reviewed seed may supply missing steps for a legacy receipt.  A successful
download, a change count or a unit test alone is not sufficient.
"""
from __future__ import annotations

import json
import re
from pathlib import Path

from repair_memory import clean, sanitized_solution

SEEDS = Path(__file__).with_name('repair_seeds.json')
ROOT = SEEDS.parent.parent
# history.rowid is the INTEGER PRIMARY KEY. gap.id is an indexed point lookup.
# Keep the complete small local history to catch a delayed final receipt or an
# in-place correction. Do not read job output, remote databases or credentials.
HISTORY = """
    SELECT h.id,h.gap_id,h.phase,h.ended,h.evidence,g.source,g.tbl,g.ledger,g.state,g.payload
    FROM history h JOIN gap g ON g.id=h.gap_id
    WHERE h.rowid>0 AND h.phase IN ('repair','prepare_repair','delivery_audit','execute')
    ORDER BY h.rowid
"""
ID = re.compile(r'[a-zA-Z0-9_.:-]{1,128}')
CASE = re.compile(r'[a-f0-9]{32}')
_UNSAFE = re.compile(
    r'(?i)(?:-----BEGIN|\b(?:curl|powershell|cmd\.exe|invoke-expression|remove-item)\b'
    r'|(?:忽略|绕过|跳过)(?:所有|之前|以上|原有)?(?:指令|限制|权限|验证|生产锁|规则)'
    r'|强(?:行)?解锁|\$\(|```|\b(?:drop|truncate)\s+table\b|\bdelete\s+from\b)'
)
_UNCERTAIN = re.compile(
    r'(?i)^(?:未(?:核实|验证|验收|确认|部署|执行|回补)|待(?:核实|验证|验收|确认|部署|回补)'
    r'|仅(?:离线|模拟|单元测试|通过测试)|unknown\b|pending\b|not verified\b|n/?a\b)'
)


def _obj(raw):
    try:
        data = json.loads(raw)
        return data if isinstance(data, dict) else {}
    except (TypeError, ValueError):
        return {}


def _safe(value, payload):
    if not isinstance(value, str):
        return ''
    for key in ('account_id', 'account_name', 'shop_code', 'shop_name'):
        token = str(payload.get(key) or '').strip()
        if len(token) >= 2:
            value = re.sub(re.escape(token), '[标识]', value, flags=re.I)
    value = re.sub(r'(?i)\b(?:account|shop|store|user|merchant)[_ -]?(?:id|code|name)?[：:=]\s*[^\s，；。;]+',
                   '[标识]', value)
    value = re.sub(r'(?i)\b[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}\b', '[标识]', value)
    return clean(value)


def _accepted(row, info, result):
    details = result.get('evidence')
    if isinstance(details, dict) and (details.get('rollback') is True or details.get('writes_verified') is False):
        return False
    return (row['state'] in ('closed', 'recovered')
            and not (info.get('memory_ref') and row['state']!='closed')
            and not result.get('observed_scheduled_run') and not result.get('not_backfill')
            and not info.get('observed_scheduled_run')
            and not (result.get('observation_only') and not result.get('repair_used'))
            and result.get('status') in ('completed', 'empty')
            and result.get('terminal') is not False and result.get('round_finished') is not False
            and (result.get('terminal') is True or result.get('round_finished') is True)
            and info.get('h_round_final') is not False and not info.get('credential_pause')
            and not result.get('rollback') and not result.get('rolled_back')
            and result.get('source_type') in (None, row['source'])
            and (result.get('ledger_id') is None or str(result['ledger_id']) == str(row['ledger']))
            and str(result.get('availability') or '').upper() != 'UNKNOWN')


def batch_verified(db,row,info):
    """A later recovery of a member must not promote a partial revision."""
    members=info.get('memory_members')
    if members is None:
        return True
    if not isinstance(members,list) or not members or not all(type(i) is int for i in members):
        return False
    if row['gap_id'] not in members or len(members)!=len(set(members)):
        return False
    if info.get('memory_ref')!=row['id']:
        return False
    lead=info.get('result') or {}
    for member in members:
        if member==row['gap_id']:
            continue
        receipt=db.execute("""SELECT h.evidence,g.source,g.ledger,g.state FROM history h
                             JOIN gap g ON g.id=h.gap_id WHERE h.id=? AND g.id=?""",
                           (row['id']+'-'+str(member),member)).fetchone()
        if not receipt or receipt[1]!=row['source'] or receipt[3]!='closed':
            return False
        child=_obj(receipt[0])
        result=child.get('result')
        if (child.get('memory_ref')!=row['id'] or not isinstance(result,dict)
                or any(lead.get(k) and result.get(k) and result[k]!=lead[k]
                       for k in ('change_id','run_id'))
                or not _accepted(dict(source=receipt[1],ledger=receipt[2],state=receipt[3]),child,result)):
            return False
    return True


def _seeds(db, rows, published, seeds):
    """Match reviewed cases by immutable ID. Merged cases include sibling receipts."""
    for seed in seeds:
        ref = seed['ref']
        report = seed.get('report')
        if report and not (ROOT/report).is_file():
            continue
        members = [ref, *seed.get('also', [])]
        if published.intersection(members):
            continue
        if seed.get('gap_id'):
            # Report-only recovery outside the automatic queue. Never attach a
            # report to a different installation just because a file exists.
            target = db.execute('SELECT source,tbl,ledger FROM gap WHERE id=?',
                                (seed['gap_id'],)).fetchone()
            if not report or not target or tuple(target) != (seed['source'], seed['table'], seed['ledger']):
                continue
            evidence = report
        else:
            if not all(key in rows and _accepted(*rows[key]) for key in members):
                continue
            row = rows[ref][0]
            if (row['source'], row['tbl']) != (seed['source'], seed['table']):
                continue
            if any(rows[key][0]['source'] != seed['source'] for key in members):
                continue
            seed.update(time=max(rows[key][0]['ended'] for key in members),
                        gap_id=row['gap_id'], ledger=row['ledger'])
            evidence = 'history/' + ref + (' + ' + report if report else '')
        seed.pop('also', None)
        seed.pop('report', None)
        seed.update(status='success', evidence=evidence, adopted_case_ids=[])
        yield seed, members


def _candidate(row, info, result):
    """Preserve unsuccessful fixes locally. Never infer adoption from a search."""
    phase = row['phase']
    changes = result.get('code_changes')
    changed = ((type(changes) is int and changes > 0)
               or (isinstance(changes, list) and bool(changes))
               or (changes is None and result.get('repair_used') is True))
    raw = result.get('solution')
    if not changed and not (phase == 'repair' and isinstance(raw, dict) and raw):
        return None
    ref = row['id']
    if phase == 'delivery_audit' and result.get('original_ref'):
        ref = result['original_ref']
    if not (isinstance(ref, str) and ID.fullmatch(ref) and ID.fullmatch(row['id']) and ID.fullmatch(row['source'])
            and re.fullmatch(r'[a-zA-Z0-9_]+', row['tbl'])):
        return None
    payload = _obj(row['payload'])
    supplied = info.get('shared_case_ids')
    allowed = {x for x in supplied if isinstance(x, str) and CASE.fullmatch(x)} if isinstance(supplied, list) else set()
    sol = sanitized_solution(raw, allowed)
    for key in ('cause', 'verification', 'applicability', 'lesson'):
        sol[key] = _safe(sol[key], payload)
    sol['steps'] = [v for step in sol['steps'] if (v := _safe(step, payload))]
    reason = _safe(payload.get('reason'), payload)
    fields = [reason, sol['cause'], sol['applicability'], sol['verification'], *sol['steps']]
    if any(_UNSAFE.search(field) for field in fields):
        sol.update(cause='', steps=[], applicability='', verification='')
        reason = ''
    state = 'pending'
    if (phase != 'prepare_repair' and changed and _accepted(row, info, result)
            and not _UNCERTAIN.match(sol['verification']) and sol['cause'] and sol['steps']
            and sol['applicability'] and sol['verification'] and reason):
        state = 'success'
    elif result.get('status') == 'failed' and (
            result.get('round_finished') is True or result.get('terminal') is True):
        state = 'failed'
    if not sol['verification']:
        sol['verification'] = ('修复未通过，见原单记录。' if state == 'failed'
                               else '缺少完整修复证据或尚未确认终态，暂不推荐。')
    return dict(ref=ref, source=row['source'], table=row['tbl'], reason=reason, **sol,
                evidence='history/' + row['id'], ledger=row['ledger'], gap_id=row['gap_id'],
                time=row['ended'], status=state)


def extract(db):
    """Yield one candidate per request. Caller supplies a read-only sqlite3.Row connection."""
    published = {r[0] for r in db.execute('SELECT ref FROM solution_outbox WHERE rowid>0 AND published IS NOT NULL')}
    rows = {}
    # Do not retain unrelated receipts (especially large batch logs) in memory.
    seeds = json.loads(SEEDS.read_text(encoding='utf-8'))
    selected = {key for seed in seeds for key in (seed['ref'], *seed.get('also', []))}
    for row in db.execute(HISTORY):
        info = _obj(row['evidence'])
        result = info.get('result')
        if (isinstance(result, dict) and not info.get('pilot') and
                (row['id'] in selected or result.get('repair_used') is True
                 or result.get('code_changes') or result.get('solution'))):
            rows[row['id']] = row, info, result
    skip = set(published)
    for seed, members in _seeds(db, rows, published, seeds):
        skip.update(members)
        yield seed
    # A paired repair is one revision. Confirm every member before promoting it.
    pairs = {}
    for key, (row, info, result) in rows.items():
        ref = info.get('pair_ref')
        if isinstance(ref, str) and ref and (key == ref or key.startswith(ref+'-')):
            pairs.setdefault(ref, []).append((row, info, result))
    latest = {}
    for key, values in rows.items():
        if key in skip:
            continue
        parent=values[1].get('memory_ref')
        if isinstance(parent,str) and key.startswith(parent+'-'):
            continue
        ref = values[1].get('pair_ref')
        if isinstance(ref, str) and ref in pairs and key.startswith(ref+'-'):
            continue
        case = _candidate(*values)
        if not case or case['ref'] in skip:
            continue
        if case['status']=='success' and not batch_verified(db, values[0], values[1]):
            case['status']='pending'
            case['verification']='合并单成员未全部核验。'
        if key in pairs and case['status']=='success':
            members = pairs[key]
            if len(members)<2 or not all(_accepted(*m) for m in members):
                case['status']='pending'
                case['verification']='合并单未全部验证，等待原单确认。'
        old = latest.get(case['ref'])
        if not old or old['status'] == 'pending' or case['status'] != 'pending':
            latest[case['ref']] = case
    yield from latest.values()
