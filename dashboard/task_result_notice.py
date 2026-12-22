"""Legacy local receipt observer; automatic Feishu delivery belongs to unknown_dispatch."""
from __future__ import annotations
import argparse
import copy
import json
import logging
import re
from pathlib import Path
import sqlite3
import subprocess
import time
from uuid import NAMESPACE_URL, uuid5

from agent_check import StdioLink
from task_result_format import build_message, outcome, terminal
from unknown_agent import config, local_result, local_runner_stopped, parse_result, remote_target
from unknown_watch import RUNTIME

LOG = logging.getLogger('task-result-notice')


def open_outbox(path):
    db = sqlite3.connect(path, timeout=15)
    db.row_factory = sqlite3.Row
    db.execute('PRAGMA journal_mode=WAL')
    db.executescript('''
        CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY,value TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS event(key TEXT PRIMARY KEY,id TEXT NOT NULL UNIQUE,gap_id INTEGER NOT NULL,
            kind TEXT NOT NULL,body TEXT NOT NULL,evidence TEXT NOT NULL,created REAL NOT NULL,
            receipt TEXT,tried REAL,attempts INTEGER NOT NULL DEFAULT 0);
        CREATE TABLE IF NOT EXISTS observed(ref TEXT PRIMARY KEY,gap_id INTEGER NOT NULL,phase TEXT NOT NULL,
            evidence TEXT NOT NULL,seen REAL NOT NULL);
        CREATE TABLE IF NOT EXISTS poll(ref TEXT PRIMARY KEY,next_at REAL NOT NULL);
    ''')
    return db


def initialize_watermark(db, latest_rowid, now):
    with db:
        db.execute('INSERT OR IGNORE INTO meta VALUES(?,?)', ('history_cursor', str(latest_rowid)))
        db.execute('INSERT OR IGNORE INTO meta VALUES(?,?)', ('since', str(now)))
    return int(db.execute("SELECT value FROM meta WHERE key='history_cursor'").fetchone()[0])


def scope_matches(req, result):
    scope = req.get('scope') or {}
    for record in (result, result.get('scope') or {}, result.get('execution_scope') or {}):
        if not isinstance(record, dict): return False
        for key in ('ledger_id', 'account_id', 'business_day'):
            if key in record and key in scope and str(record[key]) != str(scope[key]): return False
        if 'table' in record and 'table' in scope:
            left, right = str(record['table']).lower(), str(scope['table']).lower()
            if '.' not in left or '.' not in right: left, right = left.split('.')[-1], right.split('.')[-1]
            if left != right: return False
        for key in ('source', 'source_type'):
            if key in record and record[key] != req.get('source'): return False
    return True


def gap_scope(gap):
    row = json.loads(gap['payload']) if isinstance(gap['payload'], str) else gap['payload']
    scope = dict(ledger_id=gap['ledger'], table=gap['tbl'], business_day=gap['period'])
    if row.get('account_id') is not None: scope['account_id'] = row['account_id']
    return scope


def record_result(db, gap, req, result, history, now, *, verified=False, settled=False):
    gap = dict(gap)
    phase = req['phase']
    # A receipt from an unrelated request must not contribute counts or a success.
    if result.get('ref') not in (None, req['ref']) or not scope_matches(req, result):
        result = dict(status='uncertain', reason='请求号不一致')
    claim = result.get('observed_backfills')
    # A completed preflight may mention older runs while waiting for a scheduled
    # job. Keep its current check outcome; those runs are not this gap's execution.
    if phase == 'check' and result.get('status') == 'wait':
        claim = None
    if terminal(result) and isinstance(claim, dict):
        # A terminal receipt describes this run. Its audit appendix supplies counts,
        # not separate notifications for older executions or replacement reasons.
        from unknown_dispatch import audited_runs
        accepted = audited_runs({'delivery': {'ref': req['ref']}, 'scope': {'ledger_id': gap['ledger']}}, claim, now) or {}
        accepted = {key for key in accepted if any(
            entry.get('run_id') == key and entry.get('ref') in (None, req['ref'])
            and scope_matches(req, entry) for entry in claim.get('runs', []))}
        req = copy.deepcopy(req)
        previous = req.setdefault('previous', {})
        previous['counted_backfill_ids'] = sorted(set(previous.get('counted_backfill_ids') or []) | accepted)
        claim = None
    if isinstance(claim, dict) or result.get('status') == 'audited':
        from unknown_dispatch import audited_runs
        claim = claim if isinstance(claim, dict) else result
        # Whole-audit acceptance is attributable only before filtering out older runs.
        verified = verified and len(claim.get('runs') or []) == 1
        context = {'delivery': {'ref': req.get('audit_original_ref', req['ref'])}, 'scope': {'ledger_id': gap['ledger']}}
        accepted = audited_runs(context, claim, now) or {}
        if settled:
            recorded = req.get('previous', {}).get('counted_backfill_ids')
            accepted = {k: v for k, v in accepted.items() if isinstance(recorded, list) and k in recorded}
        if accepted:
            converted = []
            for entry in claim['runs']:
                if entry['run_id'] not in accepted: continue
                if entry.get('ref') not in (None, req['ref'], context['delivery']['ref']): continue
                if entry.get('ledger_id') not in (None, gap['ledger']): continue
                converted.append(dict(entry, ref=req['ref'], started=True, terminal=True))
            result = dict(ref=req['ref'], status='completed', runs=converted) if converted else uncertain('审计子记录与业务键不一致')
        elif settled and isinstance(req.get('previous', {}).get('counted_backfill_ids'), list):
            return []  # Rejected/previously counted audits do not become another execution.
        else:
            result = uncertain('审计没有确认与本单对应的完整执行记录')
    if isinstance(result.get('runs'), list) and result['runs']:
        runs, incomplete = [], False
        change_report = {k: result[k] for k in ('revision','files','modified_files','backup_root','inplace_fix') if k in result}
        child_req = copy.deepcopy(req)
        if change_report: child_req.setdefault('previous', {})['code_change_report'] = change_report
        for entry in result['runs']:
            if (not isinstance(entry, dict) or not scope_matches(req, entry) or entry.get('ref') not in (None, req['ref'])
                    or entry.get('ledger_id') not in (None, gap['ledger'])):
                incomplete = True; continue
            child = dict(entry, ref=req['ref'])
            child.pop('runs', None)
            if terminal(child): runs.append(child)
            else: incomplete = True
        verification_run = result.get('run_id') if terminal(result) else runs[0]['run_id'] if len(runs) == 1 else None
        keys = [record_result(db, gap, child_req, child, history, now,
                              verified=verified and child['run_id'] == verification_run, settled=settled) for child in runs]
        if incomplete:
            keys.append(record_result(db, gap, req, dict(status='uncertain', reason_code='incomplete_run_summary'), history, now))
        return keys
    existing = [dict(row) for row in db.execute('SELECT ref,phase,evidence,seen FROM observed WHERE gap_id=?', (gap['id'],))]
    if (not terminal(result) and result.get('reason_code') != 'incomplete_run_summary'
            and any(r['ref'].startswith(req['ref'] + ':run:') for r in existing)):
        return None  # A reused session's later turn cannot revoke an immutable completed run.
    kind, _ = outcome(phase, result, verified=verified)
    identity = 'run:' + result['run_id'] if terminal(result) else 'request:' + req['ref']
    # Source success and later central success are one success notice. Pending → verified is a new result.
    category = 'success' if kind in {'verified', 'source_success'} else kind
    key = f'{gap["id"]}:{identity}:{category}'
    previous = req.get('previous') or {}
    old_pending = req['ref'] + ':request:' + req['ref']
    saved = [r for r in existing if r['seen'] <= req.get('evidence_cutoff', now)
             and (not terminal(result) or r['ref'] != old_pending)]
    body = build_message(gap, phase, result, list(history) + saved, previous, verified=verified)
    evidence = json.dumps(dict(previous, result=result), ensure_ascii=False)
    with db:
        if terminal(result): db.execute('DELETE FROM observed WHERE ref=?', (old_pending,))
        observed_key = req['ref'] + ':' + identity
        db.execute('INSERT INTO observed VALUES(?,?,?,?,?) ON CONFLICT(ref) DO UPDATE SET evidence=excluded.evidence,seen=excluded.seen',
                   (observed_key, gap['id'], phase, evidence, now))
        db.execute('INSERT OR IGNORE INTO event(key,id,gap_id,kind,body,evidence,created) VALUES(?,?,?,?,?,?,?)',
                   (key, uuid5(NAMESPACE_URL, 'backfill-result:' + key).hex, gap['id'], kind, body, evidence, now))
    return key


def uncertain(reason):
    return dict(status='uncertain', reason=reason)


def parse_session(req, receipt, info):
    if not isinstance(info, dict): return uncertain('无法读取原会话')
    if info.get('status') not in {'idle', 'stopped', 'completed'} or info.get('queued'):
        return None
    previous = req.get('previous', {}).get('source_turn')
    if previous and (type(info.get('turns')) is not int or info['turns'] <= previous['turns']):
        return None
    final = info.get('last_result') or {}
    if final.get('is_error') or not final.get('result'): return uncertain('原会话未返回完整结果')
    result = parse_result(final['result'])
    if req.get('batch_ref') and result.get('ref') == req['batch_ref']:
        matches = [item for item in result.get('items', []) if isinstance(item, dict)
                   and item.get('ledger_id') == req.get('scope', {}).get('ledger_id')]
        if len(matches) != 1: return uncertain('批次回执没有唯一对应的业务键')
        if matches[0].get('ref') not in (None, req['ref'], req['batch_ref']):
            return uncertain('批次子记录与本次请求不一致')
        result = dict(matches[0], ref=req['ref'])
    if result.get('ref') != req['ref'] or not scope_matches(req, result):
        return uncertain('原会话回执与本次请求不一致')
    return result


def read_remote(req, receipt, *, target=None, client_factory=StdioLink):
    if not (receipt.get('session') or receipt.get('request_id')): return None
    target = target or remote_target(req)
    if not target: return uncertain('来源连接尚未配置')
    configured_peer, cfg = target
    # Read the original receiver even if new admissions now use a different receiver.
    peer = receipt.get('receiver') or configured_peer
    client = client_factory(cfg)
    try:
        client.initialize()
        session = receipt.get('session')
        if not session:
            response = client.tool('request_status', request_id=receipt['request_id'])
            info = response.get('result') or {}
            if response.get('status') != 'completed' or response.get('is_error') or not isinstance(info, dict):
                return uncertain('接单回执尚未确认')
            session = info.get('session_id')
            if not session: return None
        response = client.tool('read_session', peer=peer, session_id=session, limit=1)
        if response.get('status') != 'completed' or response.get('is_error') or response.get('error'):
            return uncertain('读取原会话结果未成功')
        return parse_session(req, receipt, response.get('result'))
    finally:
        client.close()


def send(cfg, ref, body):
    command = [cfg['lark_node'], cfg['lark_entry'], 'im', '+messages-send', '--as', 'bot',
               '--user-id', cfg['recipient'], '--text', body, '--idempotency-key', ref]
    response = subprocess.run(command, capture_output=True, encoding='utf-8', errors='replace', timeout=40,
                              creationflags=getattr(subprocess, 'CREATE_NO_WINDOW', 0))
    if response.returncode: return None
    value = json.loads(response.stdout)
    if value.get('ok') is False: return None
    data = value.get('data') or value
    return data if isinstance(data, dict) and str(data.get('message_id', '')).startswith('om_') else None


def flush(db, cfg, sender=send, *, now=None):
    now = time.time() if now is None else now
    rows = db.execute('SELECT * FROM event WHERE receipt IS NULL AND (tried IS NULL OR tried<=?) ORDER BY created,key LIMIT 10',
                      (now - 60,)).fetchall()
    sent = 0
    for row in rows:
        with db: db.execute('UPDATE event SET tried=?,attempts=attempts+1 WHERE key=?', (now, row['key']))
        try: ack = sender(cfg, row['id'], row['body'])
        except (OSError, ValueError, subprocess.TimeoutExpired):
            LOG.warning('Message pending: %s', row['id']); continue
        if ack and str(ack.get('message_id', '')).startswith('om_'):
            with db: db.execute('UPDATE event SET receipt=? WHERE key=?', (ack['message_id'], row['key']))
            sent += 1
    return sent


def histories(source, gap_id, through=None):
    clause = ' AND rowid<=?' if through is not None else ''
    params = (gap_id, through) if through is not None else (gap_id,)
    rows = []
    gap = source.execute('SELECT * FROM gap WHERE id=?', (gap_id,)).fetchone()
    for row in source.execute('SELECT id,phase,evidence FROM history WHERE gap_id=?'+clause+' ORDER BY ended,rowid', params):
        item = dict(row)
        try: item['evidence'] = json.loads(item['evidence'])
        except (ValueError, TypeError): item['evidence'] = {'result': {'status': 'uncertain'}}
        result = item['evidence'].get('result') or {}
        req = dict(ref=row['id'], scope=gap_scope(gap), source=gap['source'])
        if result.get('ref') not in (None, row['id']) or not scope_matches(req, result):
            item['evidence'] = {'result': uncertain('历史回执业务键不一致')}
        elif isinstance(result.get('runs'), list) and result.get('status') != 'audited':
            if any(not isinstance(child, dict) or not scope_matches(req, child)
                   or child.get('ref') not in (None, row['id']) for child in result['runs']):
                item['evidence'] = {'result': uncertain('历史汇总包含不匹配的子记录')}
        rows.append(item)
    return rows


def read_local(req, *, runtime=RUNTIME, stopped=local_runner_stopped):
    ref = req['ref']
    if not re.fullmatch('[0-9a-f]{32}', ref): return uncertain('本机请求号格式不正确')
    folder = Path(runtime)/'jobs'/ref
    if req.get('batch_ref'):
        batch = req['batch_ref']
        if not re.fullmatch('[0-9a-f]{32}', batch): return uncertain('批次标识不正确')
        matches = list(Path(runtime).glob('batch-notices-????-??-??/'+batch))
        if len(matches) != 1: return uncertain('未找到唯一的本机批次记录')
        folder = matches[0]
        try: end = json.loads((folder/'local-end.json').read_text(encoding='utf-8'))
        except (OSError, ValueError): return None
        if end.get('stopped') is not True: return None
        events = folder/'local.jsonl'
    else:
        if not stopped(ref): return None
        try: result = json.loads((folder/'result.json').read_text(encoding='utf-8'))
        except (OSError, ValueError): result = None
        if req['phase'] != 'notice' or result and result.get('status') != 'delivered': return result
        events = folder/'notice.jsonl'
    final = None
    try:
        with events.open(encoding='utf-8', errors='replace') as stream:
            for line in stream:
                try: item = json.loads(line)
                except ValueError: continue
                message = item.get('item') or {}
                if item.get('type') == 'item.completed' and message.get('type') == 'agent_message':
                    final = message.get('text')
    except OSError: return uncertain('未读取到原任务的完整回复')
    if not final: return uncertain('原任务结束但没有完整业务回复')
    return parse_session(req, {}, dict(status='idle', queued=0, turns=1, last_result={'result': final}))


def scan(source, outbox, *, now=None, reader=read_remote):
    now = time.time() if now is None else now
    latest = source.execute('SELECT COALESCE(MAX(rowid),0) FROM history').fetchone()[0]
    cursor = initialize_watermark(outbox, latest, now)
    rows = source.execute('SELECT rowid AS ordinal,* FROM history WHERE rowid>? ORDER BY rowid LIMIT 100', (cursor,)).fetchall()
    for row in rows:
        gap = source.execute('SELECT * FROM gap WHERE id=?', (row['gap_id'],)).fetchone()
        if gap:
            try: evidence = json.loads(row['evidence'])
            except (ValueError, TypeError): evidence = {'result': uncertain('历史回执内容不完整')}
            result = evidence.get('result') or {}
            if result:
                req = dict(ref=row['id'], phase=row['phase'], previous=evidence, source=gap['source'],
                           scope=gap_scope(gap), evidence_cutoff=row['ended'])
                if result.get('ref') not in (None, row['id']) or not scope_matches(req, result):
                    result = uncertain('历史回执业务键不一致')
                    req['previous'] = {'result': result}
                if row['phase'] == 'delivery_audit':
                    original = source.execute('SELECT ref FROM dispatch_delivery WHERE gap_id=?', (gap['id'],)).fetchone()
                    req['audit_original_ref'] = original[0] if original else ''
                last = source.execute('SELECT id FROM history WHERE gap_id=? ORDER BY ended DESC,rowid DESC LIMIT 1', (gap['id'],)).fetchone()
                verified = (gap['state'] == 'closed' and last[0] == row['id'] and
                            (terminal(result) or result.get('status') == 'audited' and result.get('full_scope_verified') is True))
                historical_gap = dict(gap, attempts=0)
                record_result(outbox, historical_gap, req, result, histories(source, gap['id'], row['ordinal']),
                              row['ended'], verified=verified, settled=True)
        with outbox: outbox.execute("UPDATE meta SET value=? WHERE key='history_cursor'", (str(row['ordinal']),))
    flights = source.execute('SELECT * FROM dispatch ORDER BY created').fetchall()
    candidates = []
    for flight in flights:
        try: receipt = json.loads(flight['receipt'])
        except (ValueError, TypeError): continue
        req = receipt.get('req')
        if not isinstance(req, dict): continue
        gap = source.execute('SELECT * FROM gap WHERE id=?', (flight['gap_id'],)).fetchone()
        if not gap: continue
        candidates.append((req, receipt, gap))
    since = float(outbox.execute("SELECT value FROM meta WHERE key='since'").fetchone()[0])
    items = source.execute('''SELECT n.* FROM dispatch_delivery n
        WHERE COALESCE(n.delivered_at,n.submitted_at,0)>=? AND (n.session_id IS NOT NULL OR n.request_id IS NOT NULL)
        AND NOT EXISTS(SELECT 1 FROM dispatch d WHERE d.id=n.ref) ORDER BY n.gap_id''', (since,)).fetchall()
    for item in items:
        gap = source.execute('SELECT * FROM gap WHERE id=?', (item['gap_id'],)).fetchone()
        if not gap: continue
        try: req = json.loads(item['payload'])
        except (ValueError, TypeError): continue
        if not isinstance(req, dict) or req.get('ref') != item['ref'] or not isinstance(req.get('scope'), dict):
            continue
        route = item['route'] or ''
        if route.startswith('operator-batch:'):
            ref = route.removeprefix('operator-batch:')
            if re.fullmatch('[0-9a-f]{32}', ref): req['batch_ref'] = ref
        receipt = dict(session=item['session_id'], request_id=item['request_id'])
        if req.get('batch_ref') and item['detail']: receipt['receiver'] = item['detail']
        candidates.append((req, receipt, gap))
    due = {row['ref']: row['next_at'] for row in outbox.execute('SELECT * FROM poll')}
    candidates.sort(key=lambda item: (due.get(item[0]['ref'], 0), item[0]['ref']))
    ready = [item for item in candidates if due.get(item[0]['ref'], 0) <= now][:4]
    for req, receipt, gap in ready:
        with outbox: outbox.execute('INSERT INTO poll VALUES(?,?) ON CONFLICT(ref) DO UPDATE SET next_at=excluded.next_at', (req['ref'], now+60))
        result = receipt.get('result')
        if result is None or result.get('status') == 'uncertain':
            try:
                result = read_local(req) if req['source'] == 'api' else reader(copy.deepcopy(req), copy.deepcopy(receipt))
            except Exception:
                LOG.exception('Read-only receipt observation deferred: %s', req['ref'])
                result = uncertain('原任务回执还未读取完整')
        if result is not None:
            record_result(outbox, gap, req, result, histories(source, gap['id']), now)
            if terminal(result):
                with outbox: outbox.execute('UPDATE poll SET next_at=? WHERE ref=?', (now+3600, req['ref']))


def cycle(outbox, source_path, cfg, *, now=None, reader=read_remote, sender=send, preview=False):
    try:
        source = sqlite3.connect(Path(source_path).resolve().as_uri()+'?mode=ro', uri=True, timeout=10)
        source.row_factory = sqlite3.Row
        try: scan(source, outbox, now=now, reader=reader)
        finally: source.close()
    except Exception:
        LOG.exception('Read-only outcome scan deferred')
    # A completed check/repair preparation is not a completed recovery round.
    # Keep receipts for diagnosis; only unknown_dispatch may automatically send
    # verified success or an exhausted three-backfill/two-repair round.
    return 0


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--once', action='store_true')
    parser.add_argument('--preview', action='store_true', help='Observe and persist outcomes without sending')
    args = parser.parse_args()
    RUNTIME.mkdir(parents=True, exist_ok=True)
    logging.basicConfig(filename=RUNTIME/'task-result-notice.log', level=logging.INFO,
                        format='%(asctime)s %(levelname)s %(message)s', encoding='utf-8')
    LOG.info('Legacy observer records receipts only; automatic Feishu delivery is disabled')
    from unknown_dispatch import service_lock
    with service_lock(RUNTIME/'task-result-notice.lock'):
        db = open_outbox(RUNTIME/'task-result-outbox.sqlite3')
        try:
            while True:
                try:
                    cycle(db, RUNTIME/'state.sqlite3', config(), preview=args.preview)
                except Exception: LOG.exception('Result notification pass deferred')
                if args.once: break
                time.sleep(15)
        finally: db.close()


if __name__ == '__main__': main()
