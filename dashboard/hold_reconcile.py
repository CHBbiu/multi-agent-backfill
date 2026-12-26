"""Reconcile completed original work. Never infer a business verdict or unlock its job."""
import hashlib
import json
import logging
import time
from datetime import datetime
from contextlib import closing

import resource_exit
import storage
import task_budget
import tracking_scope
import exit_review

INTERVAL = 300
SOURCES = tuple('rpa_'+n for n in 'CDGHIJK')
NOTE = '已核对原单退出并撤销本单调度占位，业务结果另计'
QUIET = ('exited','no_queue','no_process','no_lock','no_download','no_write','no_deploy','no_rollback')
PENDING = ('pending_acceptance','restore_pending','rollback_pending','deployment_pending',
           'lock_held','pending_export','browser_active','pending_download','waiting_rollback')


def init(db):
    with db:
        db.execute("""CREATE TABLE IF NOT EXISTS hold_reconcile(
            ref TEXT PRIMARY KEY,gap_id INTEGER,stage TEXT,detail TEXT,
            checked REAL,next_check REAL,proof TEXT)""")
        db.execute("""CREATE TABLE IF NOT EXISTS expired_receipt_archive(
            ref TEXT PRIMARY KEY,gap_id INTEGER,record TEXT,ended REAL)""")


def signature(packet):
    # Poll timestamps can advance, the original execution must not change.
    watch=packet.get('execution_watch') or {}
    body=[packet.get(k) for k in ('req','receiver','request_id','session','result','observed_end',
          'audit','source_turn','restatement_id','restatement_turn','last_h_audit','last_i_audit',
          'last_expired_audit','source_active','restatement_pending','j_uu','execution_watch')]
    body.append([watch.get(k) for k in ('ref','session','turn')])
    return hashlib.sha256(json.dumps(body,sort_keys=True).encode()).hexdigest()


def base_ok(f,packet,now):
    req=packet['req']
    result=packet.get('result') or {}
    watch=packet.get('execution_watch') or {}
    audit=packet.get('audit') or {}
    scope=req['scope']
    turn=packet.get('source_turn') or {}
    return bool(req.get('source') in SOURCES and not req.get('pilot') and not req.get('delivery')
        and req.get('phase')==f['phase'] and f['phase'] in ('execute','repair','prepare_repair','check')
        and f['id']==req.get('ref') and f['machine']=='tracking:'+f['id']
        and f['scope'] in (scope['table'].split('.')[-1].casefold(),f['machine'])
        and packet.get('guard') and packet.get('submission_started')
        and packet.get('receiver') in resource_exit.receivers(req['source'])
        and packet.get('request_id') and packet.get('session') and packet.get('observed_end')
        and f['created']<=packet['observed_end']<=now+30
        and not tracking_scope.live(packet) and exit_review._clear(packet) and exit_review._clear(result)
        and (not watch or (watch.get('session')==packet['session'] and watch.get('ref')==f['id']))
        and (not audit or audit.get('read_finished') is True)
        and not (packet.get('j_uu') or {}).get('committed')
        and (not packet.get('restatement_pending') or
             (type(packet.get('restatement_turn')) is int
              and turn.get('turns')==watch.get('turn')==packet['restatement_turn']
              and turn.get('peer')==packet['receiver'] and turn.get('session_id')==packet['session']
              and packet.get('result_at') and result.get('ref')==f['id']))
        and result.get('ref',f['id'])==f['id'] and not task_budget.in_flight(result)
        and not any(obj.get(k) for obj in (packet,result) for k in PENDING)
        and not any(result.get(k) is False for k in ('process_exited','no_inflight','lock_released'))
        and (task_budget.expired(req,now) or packet.get('task_expired')))


def valid(f,packet,proof,now):
    if not isinstance(proof,dict) or not base_ok(f,packet,now):
        return False
    req=packet['req']
    t=proof.get('checked_at')
    if packet.get('source_active') and not proof.get('review'):
        return False
    since=(packet.get('execution_watch') or {}).get('since') or f['created']
    if (not exit_review._clear(proof) or proof.get('scope',req['scope'])!=req['scope']
            or proof.get('source_type',req['source'])!=req['source']
            or (proof.get('run_id') and (packet.get('result') or {}).get('run_id',proof['run_id'])!=proof['run_id'])):
        return False
    return (proof.get('ref')==req['ref'] and proof.get('session')==packet['session']
            and proof.get('source')==req['source']
            and type(t) in (float,int) and max(f['created'],since-30)<=t<=now+30
            and all(proof.get(k) is True for k in QUIET)
            and not task_budget.in_flight(proof) and not any(proof.get(k) for k in PENDING)
            and not (proof.get('request_id') and proof['request_id']!=packet['request_id']))


def reviewed(f,packet,reply,now):
    """Import one authenticated operator review. Never read untrusted inbox files."""
    req=packet['req']
    scope=req['scope']
    review=reply['review']
    item=reply['result']
    if (not base_ok(f,packet,now) or review.get('receiver')!=packet['receiver']
        or not review.get('finished') or not review.get('session') or review['session']==packet['session']
        or not review.get('request_id') or review['request_id']==packet['request_id']
        or item.get('phase')!=f['phase'] or item.get('session')!=packet['session']
        or item.get('request_id')!=packet['request_id'] or item.get('ref')!=f['id']
        or any(item.get(k)!=scope[k] for k in ('ledger_id','table','business_day'))
        or set(review.get('members',()))!=task_budget.members(f['gap_id'],packet)
        or not item.get('evidence') or not all(item.get(k) is True for k in
            (*resource_exit.QUIET,'no_pending_export','original_ended','no_pending_rollback'))
        or type(item.get('original_started')) is not bool
        or (not item['original_started'] and item.get('production_unchanged') is not True)
        or task_budget.in_flight(item) or any(item.get(k) for k in PENDING)):
        return None
    run=(packet.get('result') or {}).get('run_id')
    if run and run!=item.get('run_id'):
        return None
    checked=datetime.fromisoformat(item['checked_at'])
    if checked.tzinfo is None or checked.timestamp()<packet['observed_end']:
        return None
    return dict.fromkeys(QUIET,True) | dict(ref=f['id'],source=req['source'],session=packet['session'],
        request_id=packet['request_id'],scope=scope,checked_at=checked.timestamp(),review=reply)


def candidate(packet):
    # Hints trigger an original-session read, never a release by themselves.
    return bool((packet.get('result') or {}).get('exit_proof') or packet.get('resource_exit'))


def record(db,f,stage,detail,now,proof=None):
    db.execute("""INSERT INTO hold_reconcile VALUES(?,?,?,?,?,?,?)
        ON CONFLICT(ref) DO UPDATE SET gap_id=excluded.gap_id,stage=excluded.stage,
        detail=excluded.detail,checked=excluded.checked,next_check=excluded.next_check,
        proof=coalesce(excluded.proof,hold_reconcile.proof)
        WHERE hold_reconcile.stage!='released'""",
        (f['id'],f['gap_id'],stage,detail,now,None if stage=='released' else now+INTERVAL,
         json.dumps(proof,ensure_ascii=False) if proof else None))


def snapshot(db,f):
    row=db.execute("SELECT * FROM dispatch WHERE id=?",(f['id'],)).fetchone()
    return bool(row and dict(row)==dict(f) and
        not db.execute("SELECT 1 FROM history WHERE id=?",(f['id'],)).fetchone())


def match(job,gap,packet,d):
    req=packet['req']
    scope=req['scope']
    row=json.loads(gap['payload'])
    account=d.ledger_account_id(row)
    period,week=d.reservation_dates(row)
    if not job or job.get('started_at') or job.get('worker_id'):
        return False
    native=json.loads(job['native_spec'])
    pair=req.get('paired_batch') or {}
    return (job['id']==req['ref'] and gap['source']==job['source_type']==req['source']
            and gap['tbl']==scope['table']==job['table_name']==row['table_name']
            and job['job_code']==scope['job_code']==row['job_code']
            and gap['ledger']==scope['ledger_id']==row['id']
            and gap['period']==scope['business_day']==row['period'] and str(job['period'])==period
            and job['account_id']==(account if account is not None else -gap['ledger'])
            and job['account_name']==(row.get('account_name') or '')
            and native.get('period_type')==row['period_type']
            and (not week or native.get('ledger_period')==row['period'])
            and set(native.get('paired_tables',()))==set(pair.get('members',{})))


def released(job):
    return bool(job and job['state']=='AUTO_EXPIRED' and job['active'] is None and job['message']==NOTE)

def settle(db,conn,f,d,proof=None,now=None):
    """Commit intent, compare under both queue locks, confirm MySQL, archive locally.

    A crash after MySQL commit leaves a replayable intent. No blanket UPDATE,
    no worker locks, no business writes, no synthetic READY or notifications.
    """
    now=time.time() if now is None else now
    packet=json.loads(f['receipt'])
    ref=f['id']
    sig=signature(packet)
    if db.in_transaction:
        raise RuntimeError('exit reconciliation requires its own transaction')
    with db:
        db.execute('BEGIN IMMEDIATE')
        if not snapshot(db,f):
            return False
        old=db.execute('SELECT * FROM hold_reconcile WHERE ref=?',(ref,)).fetchone()
        saved=json.loads(old['proof']) if old and old['proof'] else {}
        if not proof and saved.get('signature')==sig:
            proof=saved['proof']
        if (not valid(f,packet,proof,now) or proof.get('request_id')!=packet['request_id']
                or proof.get('scope')!=packet['req']['scope']):
            record(db,f,'verify','待原单确认进程、排队、锁、导出、写入、部署与回退已结束',now)
            return False
        record(db,f,'releasing','已核实原单退出，等待核对调度占位',now,dict(signature=sig,proof=proof))
    with d.queue_admission(conn),db:
        db.execute('BEGIN IMMEDIATE')
        if not snapshot(db,f):
            return False
        gap=db.execute('SELECT * FROM gap WHERE id=?',(f['gap_id'],)).fetchone()
        ids=task_budget.members(f['gap_id'],packet)
        for gid in ids:
            item=db.execute("""SELECT g.source,t.deadline FROM gap g JOIN task_clock t ON t.gap_id=g.id
                               WHERE g.id=?""",(gid,)).fetchone()
            if (not item or item['source']!=packet['req']['source'] or item['deadline']>now
                or db.execute('SELECT 1 FROM dispatch WHERE gap_id=? AND id!=?',(gid,ref)).fetchone()):
                record(db,f,'mismatch','同单成员的时限或归属待核实',now)
                return False
        with storage.transaction(conn):
            sql=f'SELECT * FROM {d.JOB_TABLE} WHERE id=%s FOR UPDATE'
            job=d.one(conn,sql,(ref,))
            if not match(job,gap,packet,d) or not (
                    job['state']=='AUTO_HELD' and job['active']==1 or released(job)):
                record(db,f,'mismatch','原单与调度占位的范围、状态或执行者不一致',now)
                return False
            if not released(job):
                d.release(conn,ref,'AUTO_EXPIRED',NOTE)
                if not released(d.one(conn,sql,(ref,))):
                    raise RuntimeError('reservation release not confirmed')
        archive=dict(flight=dict(f),proof=proof,session=packet['session'],members=sorted(ids))
        db.execute('INSERT INTO expired_receipt_archive VALUES(?,?,?,?)',
                   (ref,gap['id'],json.dumps(archive,ensure_ascii=False,default=str),now))
        if db.execute('DELETE FROM dispatch WHERE id=? AND receipt=? AND machine=?',
                      (ref,f['receipt'],f['machine'])).rowcount!=1:
            raise RuntimeError('reservation version changed')
        for gid in ids:
            db.execute("""UPDATE gap SET state='timed_out',detail=? WHERE id=?
                       AND state IN ('uncertain','assigned','waiting','timed_out')""",
                       (task_budget.REASON+'。'+NOTE,gid))
            db.execute("""UPDATE timeout_queue SET status='expired',detail=?,updated=?,next_check=?
                     WHERE gap_id=? AND status NOT IN ('resolved','manual')""",
                     (NOTE,now,now,gid))
        record(db,f,'released',NOTE,now)
    logging.info('Confirmed reservation release %s, members=%d',ref,len(ids))
    return True


def reconcile_one(db,conn,f,d,*,read_remote=False):
    packet=json.loads(f['receipt'])
    proof=None
    now=time.time()
    if read_remote and base_ok(f,packet,now):
        old=db.execute('SELECT proof FROM hold_reconcile WHERE ref=?',(f['id'],)).fetchone()
        if not old or not old[0] or json.loads(old[0])['signature']!=signature(packet):
            proof=exit_review.check(db,packet,now)
            if proof:
                proof.update(request_id=packet['request_id'],scope=packet['req']['scope'])
    return settle(db,conn,f,d,proof)


def never_started_valid(f, packet, probe, now):
    """Validate a read-only probe for a reservation that never submitted work.

    Some legacy repair reservations were created before an AI Link request was
    actually sent.  A session id can still exist when the request was only
    prepared and never submitted.  A source-side read-only probe may release
    only that reservation when every original-work flag is explicitly clear.
    """
    req = packet.get('req') or {}
    if (not isinstance(probe, dict) or not isinstance(req, dict)
            or req.get('source') not in SOURCES
            or probe.get('ref') != req.get('ref')
            or probe.get('started') is not False
            or any(probe.get(key) is not False for key in (
                'queued', 'process_running', 'lock_held', 'pending_download',
                'pending_write', 'pending_deploy', 'pending_rollback'))):
        return False
    # A prepared AI Link session is acceptable only when the source confirms
    # that the original request was never submitted.  This distinguishes an
    # abandoned preflight from a real request that merely went quiet.
    if (packet.get('session') or packet.get('request_id')
            or packet.get('submission_started') is True):
        if probe.get('preflight_only') is not True or probe.get('submission_started') is not False:
            return False
    if probe.get('source') not in (None, req.get('source')):
        return False
    checked = probe.get('checked_at')
    if isinstance(checked, str):
        try:
            checked = datetime.fromisoformat(checked).timestamp()
        except (TypeError, ValueError):
            return False
    if type(checked) not in (int, float) or not f['created'] <= checked <= now + 30:
        return False
    return True


def settle_never_started(db, conn, f, d, probe, *, now=None):
    """Release a verified preflight reservation without starting a collector."""
    now = time.time() if now is None else now
    if db.in_transaction:
        raise RuntimeError('never-started reconciliation requires its own transaction')
    packet = json.loads(f['receipt'])
    if not never_started_valid(f, packet, probe, now):
        return False
    with db:
        db.execute('BEGIN IMMEDIATE')
        if not snapshot(db, f):
            return False
        gap = db.execute('SELECT * FROM gap WHERE id=?', (f['gap_id'],)).fetchone()
        members = task_budget.members(f['gap_id'], packet)
        for gid in members:
            item = db.execute("""SELECT g.source,t.deadline FROM gap g JOIN task_clock t ON t.gap_id=g.id
                               WHERE g.id=?""", (gid,)).fetchone()
            if (not item or item['source'] != packet['req']['source']
                    or item['deadline'] > now
                    or db.execute('SELECT 1 FROM dispatch WHERE gap_id=? AND id!=?', (gid, f['id'])).fetchone()):
                record(db, f, 'mismatch', '未启动占位成员的归属或截止时间待核实', now)
                return False

    # The local SQLite transaction must be closed before queue_admission starts
    # its own transaction.  Holding both transactions open caused the verified
    # never-started path to fail with "cannot start a transaction within a
    # transaction", leaving the old reservation in place forever.
    with d.queue_admission(conn), db:
        db.execute('BEGIN IMMEDIATE')
        if not snapshot(db, f):
            return False
        gap = db.execute('SELECT * FROM gap WHERE id=?', (f['gap_id'],)).fetchone()
        with storage.transaction(conn):
            job = d.one(conn, f'SELECT * FROM {d.JOB_TABLE} WHERE id=%s FOR UPDATE', (f['id'],))
            if not match(job, gap, packet, d) or not (job['state'] == 'AUTO_HELD' and job['active'] == 1):
                record(db, f, 'mismatch', '未启动占位与任务库状态不一致', now)
                return False
            d.release(conn, f['id'], 'AUTO_EXPIRED', NOTE)
            if not released(d.one(conn, f'SELECT * FROM {d.JOB_TABLE} WHERE id=%s FOR UPDATE', (f['id'],))):
                raise RuntimeError('reservation release not confirmed')
        archive = dict(flight=dict(f), probe=probe, never_started=True,
                       members=sorted(members))
        db.execute('INSERT INTO expired_receipt_archive VALUES(?,?,?,?)',
                   (f['id'], gap['id'], json.dumps(archive, ensure_ascii=False), now))
        if db.execute('DELETE FROM dispatch WHERE id=? AND receipt=? AND machine=?',
                      (f['id'], f['receipt'], f['machine'])).rowcount != 1:
            raise RuntimeError('reservation version changed')
        for gid in members:
            db.execute("""UPDATE gap SET state='timed_out',detail=? WHERE id=?
                       AND state IN ('uncertain','assigned','waiting','timed_out')""",
                       (task_budget.REASON + '。' + NOTE, gid))
            db.execute("""UPDATE timeout_queue SET status='expired',detail=?,updated=?,next_check=?
                     WHERE gap_id=? AND status NOT IN ('resolved','manual')""",
                       (NOTE, now, now, gid))
        record(db, f, 'released', '已核实原回补从未启动，释放旧占位', now,
               dict(never_started=True, probe=probe))
    logging.info('Released never-started reservation %s, members=%d', f['id'], len(members))
    return True


def after_poll(db,conn,ref,d):
    if db.in_transaction or conn is None or conn is d.DEFER_H_RELEASE:
        return
    f=db.execute("SELECT * FROM dispatch WHERE id=? AND machine='tracking:'||id",(ref,)).fetchone()
    if f and candidate(json.loads(f['receipt'])):
        last=db.execute('SELECT next_check FROM hold_reconcile WHERE ref=?',(ref,)).fetchone()
        if not last or not last[0] or last[0]<=time.time():
            reconcile_one(db,conn,f,d,read_remote=True)


def sweep(d):
    with closing(d.worker_db()) as db, closing(d.connect(d.ENV)) as conn:
        now=time.time()
        rows=db.execute("""SELECT d.* FROM dispatch d JOIN task_clock t ON d.gap_id=t.gap_id
            WHERE d.machine='tracking:'||d.id AND t.deadline<=?
            ORDER BY d.created""",(now,)).fetchall()
        for f in rows:
            try:
                if json.loads(f['receipt'])['req']['source'] in SOURCES:
                    reconcile_one(db,conn,f,d,read_remote=True)
            except Exception:
                logging.exception('Original reservation check deferred %s',f['id'])
        # idx_queue(source_type,state,created_at). An orphan is never evidence of exit.
        marks=','.join(['%s']*len(SOURCES))
        held=d.query(conn,f"""SELECT id,source_type FROM {d.JOB_TABLE}
               WHERE source_type IN ({marks}) AND state='AUTO_HELD' AND active=1""",SOURCES)
        with db:
            for job in held:
                if not db.execute('SELECT 1 FROM dispatch WHERE id=?',(job['id'],)).fetchone():
                    record(db,dict(id=job['id'],gap_id=None),'mismatch',
                           job['source_type']+' 缺本地主单，仅预警，未撤销占位',now)
        logging.info('Original reservation sweep checked=%s held=%s',len(rows),len(held))
