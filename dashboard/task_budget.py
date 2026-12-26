"""Durable wall-clock budget for one unresolved RPA gap, independent of relay IDs."""
import json
import logging
import time
from datetime import datetime, timedelta, timezone

LIMIT = 90 * 60
ADMISSION_REVIEW = 10 * 60
ADMISSION_TRACK = 30 * 60
MAX_AGE = 24 * 3600
QUIET = 30 * 60
REASON = '同一缺口已达90分钟最终时限，禁止再次自动回补或修复，仅核实原单'


def applies(req):
    return ((req.get('source','').startswith('rpa_') or req.get('source')=='api') and not req.get('pilot')
            and bool(req.get('automatic_report_day') or req.get('indexed_since')
                     or req.get('h_recovery') or req.get('task_deadline')))


def tracking_only(db,flight):
    """Consult the current seat even when a poll owns an older receipt snapshot."""
    return bool(db.execute("SELECT 1 FROM dispatch WHERE id=? AND machine='tracking:'||id",
                           (flight['id'],)).fetchone())


def _execution_evidence(record):
    if not isinstance(record,dict):
        return False
    if record.get('started') or record.get('run_id'):
        return True
    evidence=record.get('evidence')
    return any(_execution_evidence(item) for item in
               (evidence if isinstance(evidence,list) else [evidence]))


def _review_clock(packet, created, start, basis):
    """A review consumes the shared deadline without proving the original started.

    Older clocks also used 'running' for reviewers. The original session and
    previous reviews can be absent on restart, so never infer this from age alone.
    """
    if start < created or basis not in ('running','first_terminal_observation','saved'):
        return False
    req=packet['req']
    result=packet.get('result') or {}
    if (req.get('source')=='api' or not packet.get('request_id')
            or not packet.get('audit_needed') or not isinstance(result,dict)
            or result.get('status') not in (None,'uncertain')
            or any(packet.get(k) for k in ('execution_watch','observed_end','local_started'))
            or (packet.get('j_uu') or {}).get('confirmed_start')):
        return False
    import tracking_scope
    if tracking_scope.live(packet):
        return False
    reviewed=False
    for part in (packet,packet.get('audit'),packet.get('last_i_audit'),
                 packet.get('last_h_audit'),packet.get('last_expired_audit'),
                 *(packet.get('failed_audits') or [])):
        if not isinstance(part,dict):
            continue
        for evidence in (part,part.get('result'),part.get('last_answer')):
            if _execution_evidence(evidence) or in_flight(evidence):
                return False
        if part is packet or not part.get('ref') or part.get('ref')==req['ref']:
            continue
        watch=part.get('execution_watch') or {}
        if (part.get('observed_end') or (watch.get('session') and watch['session']==part.get('session')
                and watch.get('ref')==part['ref'] and watch.get('since'))):
            reviewed=True
    return reviewed


def admission_age(db,flight,now):
    """Time holding a seat without a start. Never used as execution time."""
    packet=json.loads(flight['receipt'])
    req=packet.get('req') or {}
    if req.get('ref')!=flight['id'] or not applies(req):
        return 0
    clock=db.execute('SELECT started,basis FROM task_clock WHERE gap_id=?',(flight['gap_id'],)).fetchone()
    if clock and not _review_clock(packet,flight['created'],*clock):
        return 0
    return max(0,now-flight['created'])


def _review_admissions(db,now):
    # Keep the receipt byte-identical for an in-flight poll. A later running
    # observation binds the real deadline but must not reclaim the released seat.
    pending=db.execute("""SELECT d.id,d.machine,d.gap_id,d.receipt,d.created,t.started,t.basis FROM dispatch d
        LEFT JOIN task_clock t ON t.gap_id=d.gap_id
        WHERE d.machine!='tracking:'||d.id AND d.created<=?""",
        (now-ADMISSION_REVIEW,)).fetchall()
    for ref,seat,gid,raw,created,start,basis in pending:
        packet=json.loads(raw)
        req=packet.get('req') or {}
        if not applies(req) or req.get('ref')!=ref:
            continue
        if start is None and bind(db,gid,packet,now) is not None:
            start,basis=db.execute('SELECT started,basis FROM task_clock WHERE gap_id=?',(gid,)).fetchone()
        if start is not None and not _review_clock(packet,created,start,basis):
            continue
        db.execute("""CREATE TABLE IF NOT EXISTS admission_review (
                        ref TEXT PRIMARY KEY, checked_at REAL NOT NULL)""")
        if db.execute("INSERT OR IGNORE INTO admission_review VALUES (?,?)",(ref,now)).rowcount:
            logging.info('Admission pending for 10 minutes. Check original %s on %s',ref,seat)
        if now-created>=ADMISSION_TRACK and db.execute("""
                UPDATE dispatch SET machine='tracking:'||id WHERE id=? AND machine=? AND receipt=?
                AND (SELECT started FROM task_clock WHERE gap_id=dispatch.gap_id) IS ?""",
                (ref,seat,raw,start)).rowcount:
            logging.info('Returned seat=%s for gap=%s after 30 minutes without a confirmed start. '
                         'Tracking original %s',seat,gid,ref)


def expired(req, now=None):
    until=min((req[k] for k in ('task_deadline','episode_until') if req.get(k)),default=None)
    return bool(until and (time.time() if now is None else now)>=until)


def in_flight(record):
    """Never convert a timeout into clearance, even if a late message claims success."""
    if not isinstance(record,dict):
        return False
    if any(record.get(k) for k in ('process_active','active_backfill_process','queue_count',
            'pending_write','pending_job','delayed_retry','deployment_pending','unfinished_commands')):
        return True
    ev=record.get('evidence')
    return any(in_flight(e) for e in (ev if isinstance(ev,list) else [ev]))


def members(gap_id, packet):
    req=packet['req']
    ids={gap_id}
    ids.update(packet.get('members') or ())
    for key in ('range_batch','paired_batch'):
        ids.update(m['id'] for m in (req.get(key) or {}).get('members',{}).values())
    for key in ('d_batch','shopee_batch'):
        batch=req.get(key)
        if isinstance(batch,dict):
            ids.update(map(int,batch.get('members',{})))
    return ids


def _record(db, ids, start, basis):
    db.executemany("""INSERT INTO task_clock(gap_id,started,deadline,basis) VALUES(?,?,?,?)
        ON CONFLICT(gap_id) DO UPDATE SET started=excluded.started,deadline=min(task_clock.deadline,excluded.deadline),
        basis=excluded.basis WHERE task_clock.started>excluded.started""",
        [(i,start,start+LIMIT,basis) for i in ids])


def _inherit_open(db, where, params):
    """Keep the earliest bounds of concurrent copies of an unresolved business scope."""
    db.execute(f"""INSERT INTO task_clock(gap_id,started,deadline,basis,expired_at)
        SELECT g.id,min(t.started),min(t.deadline),'same_open_scope',min(t.expired_at)
        FROM gap g JOIN gap old ON old.identity=g.identity AND old.id<>g.id
        JOIN task_clock t ON t.gap_id=old.id
        WHERE g.state NOT IN ('closed','recovered') AND old.state NOT IN ('closed','recovered')
          AND {where}
        GROUP BY g.id
        ON CONFLICT(gap_id) DO UPDATE SET started=min(started,excluded.started),
            deadline=min(deadline,excluded.deadline),basis=excluded.basis,
            expired_at=CASE WHEN expired_at IS NULL OR excluded.expired_at<expired_at
                            THEN excluded.expired_at ELSE expired_at END
        WHERE started>excluded.started OR deadline>excluded.deadline
           OR (excluded.expired_at IS NOT NULL AND (expired_at IS NULL OR expired_at>excluded.expired_at))""",
        params)


def bind(db, gap_id, packet, now):
    """Caller holds the receipt transaction. First observed running turn wins."""
    req=packet['req']
    if not applies(req):
        return None
    ids=members(gap_id,packet)
    marks=','.join('?' for _ in ids)
    # A second ledger can appear between the admission scan and the first receipt.
    # A standalone executor clock may have no dispatcher gap table.
    if db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='gap'").fetchone():
        _inherit_open(db,f'g.id IN ({marks})',tuple(ids))
    stored=db.execute(f"""SELECT gap_id,started,basis,min(deadline,coalesce(expired_at,deadline)) FROM task_clock
                          WHERE gap_id IN ({marks})""",tuple(ids)).fetchall()
    starts=[(s,b) for _,s,b,_ in stored]
    # An inherited cap can be shorter than 90 minutes. On replay it is not
    # evidence that the actual start preceded the stored start by that margin.
    if (req.get('task_deadline') and req.get('task_deadline')!=req.get('episode_until')
            and not any(end<=req['task_deadline'] for *_,end in stored)):
        starts.append((req['task_deadline']-LIMIT,'saved'))
    for part in (packet,packet.get('audit'),packet.get('last_i_audit'),packet.get('last_h_audit'),
                 packet.get('last_expired_audit')):
        if not part:
            continue
        watch=part.get('execution_watch') or {}
        if (watch.get('session') and watch['session']==part.get('session')
                and watch.get('ref')==(req['ref'] if part is packet else part.get('ref'))
                and isinstance(watch.get('since'),(int,float)) and 0<watch['since']<=now):
            starts.append((watch['since'],'running'))
        if part.get('observed_end') and not part.get('execution_watch'):
            starts.append((part['observed_end'],'first_terminal_observation'))
    uu=packet.get('j_uu') or {}
    if uu.get('confirmed_start'):
        starts.append((uu['confirmed_start'],'uu'))
    if packet.get('local_started'):
        starts.append((packet['local_started'],'local_claim'))
    cap=db.execute(f'SELECT min(until_at) FROM timeout_queue WHERE gap_id IN ({marks})',tuple(ids)).fetchone()[0]
    if req.get('episode_until'):
        cap=min(cap,req['episode_until']) if cap else req['episode_until']
    if cap is not None:
        req['episode_until']=cap
    if not starts:
        return None
    start,basis=min(starts,key=lambda x:x[0])
    if len(stored)!=len(ids) or any(s>start for _,s,_,_ in stored):
        _record(db,ids,start,basis)
    bound=min([start+LIMIT]+[end for *_,end in stored])
    req['task_deadline']=min(bound,cap) if cap else bound
    if req['task_deadline']<start+LIMIT:
        db.execute(f'UPDATE task_clock SET deadline=min(deadline,?) WHERE gap_id IN ({marks})',
                   (req['task_deadline'],*ids))
    return req['task_deadline']


def fixed_wait(result, ledger, table):
    """Only a C fixed collector's explicit pre-launch resource refusal qualifies."""
    if not isinstance(result, dict):
        return False
    marker = result.get('cd_execution')
    if not isinstance(marker, dict) or marker.get('version') != 'cd-fixed-2' or marker.get('peer') != 'rpa_C':
        return False
    if (result.get('status') != 'wait' or result.get('started') is not False
            or result.get('source_type') != 'rpa_C'
            or result.get('reason') not in (
                '原定时任务、档案或业务锁占用，未启动', '原任务锁已占用，未启动',
                '原定时任务或业务锁占用，执行器拒绝启动', '拼多多业务锁或原进程仍在使用，未启动')
            or not all(result.get(k) is True for k in (
                'confirmed_not_started', 'production_unchanged', 'observation_only'))
            or any(result.get(k) for k in ('repair_used', 'code_changes', 'deployment_pending',
                                           'scheduled_run_id', 'task_id', 'pending_write'))
            or _execution_evidence(result) or in_flight(result)):
        return False
    targets = marker.get('targets')
    return (ledger and table and result.get('ledger_id') == ledger and result.get('table') == table
            and isinstance(targets, list) and any(isinstance(t, dict)
            and t.get('ledger_id') == ledger and t.get('table') == table
            and all(t.get(k) == result.get(k) for k in (
                'business_day', 'account_id', 'account_name', 'job_code')) for t in targets))


def discard_wait_clock(db, gap, flight, req, result):
    """Undo only this submission's provisional timer, in the verdict transaction."""
    if (req.get('source') != 'rpa_C' or req.get('phase') != 'execute'
            or req.get('cd_direct') != 'cd-fixed-2' or req.get('episode_until')
            or gap['attempts'] or not req.get('ref') or result.get('ref') != req['ref']
            or 'created' not in flight.keys() or not flight['created']
            or not fixed_wait(result, gap['ledger'], gap['tbl'])):
        return
    gid = gap['id']
    if db.execute('SELECT 1 FROM timeout_queue WHERE gap_id=?', (gid,)).fetchone():
        return
    db.execute("""DELETE FROM task_clock WHERE gap_id=? AND started>=?
                  AND expired_at IS NULL AND basis IN ('running','first_terminal_observation')""",
               (gid, flight['created']))


def migrate(db,now):
    """Old dispatches saved running timestamps, older settled turns often only an end.
    Never use queue entry, reservation, report, submission or stop acknowledgement as start.
    """
    with db:
        db.execute('BEGIN IMMEDIATE')
        # Legacy readiness checks deleted the first clock and allowed new rounds.
        # Restore the earliest start before binding any old in-flight receipt.
        db.execute("""INSERT INTO task_clock(gap_id,started,deadline,basis)
            SELECT q.gap_id,q.first_start,min(q.first_start+?,q.until_at),'original_timeout'
            FROM timeout_queue q JOIN gap g ON g.id=q.gap_id
            WHERE g.state NOT IN ('closed','recovered')
                OR EXISTS (SELECT 1 FROM dispatch d WHERE d.gap_id=q.gap_id)
            ON CONFLICT(gap_id) DO UPDATE SET started=min(started,excluded.started),
                deadline=min(deadline,excluded.deadline),basis=excluded.basis
            WHERE started>excluded.started OR deadline>excluded.deadline""",(LIMIT,))
        for gap_id,ended,raw in db.execute("""SELECT g.id,h.ended,h.evidence FROM gap g
                JOIN history h ON h.gap_id=g.id LEFT JOIN task_clock t ON t.gap_id=g.id
                WHERE t.gap_id IS NULL AND (g.source GLOB 'rpa_[B-Z]' OR g.source='api')
                AND NOT EXISTS(SELECT 1 FROM timeout_queue z WHERE z.gap_id=g.id)
                AND g.state NOT IN ('closed','recovered') ORDER BY h.ended""").fetchall():
            proof=json.loads(raw)
            result=proof.get('result') or {}
            if not isinstance(result,dict):
                result={}
            if (not proof.get('last_agent_timeout')
                    and fixed_wait(result, result.get('ledger_id'), result.get('table'))):
                continue
            ev=result.get('evidence')
            timeout=proof.get('last_agent_timeout') or {}
            if timeout.get('session') and timeout.get('turn') and 0<(timeout.get('since') or 0)<=ended:
                _record(db,[gap_id],timeout['since'],'prior_watch')
            elif (proof.get('source_turn') or result.get('started') is True and result.get('run_id')
                  or isinstance(ev,dict) and ev.get('original_session') and ev.get('turn_status')=='completed'):
                _record(db,[gap_id],ended,'legacy_terminal_bound')
        for row in db.execute('SELECT gap_id,receipt FROM dispatch').fetchall():
            bind(db,row[0],json.loads(row[1]),now)
    sweep(db,now)


def sweep(db,now):
    """Prevent cooldown, another UNKNOWN or an unrelated new request from reviving a gap."""
    from unknown_watch import work_days
    days=work_days(now)
    with db:
        # Repeated entries for the same still-open business scope share a budget.
        # A genuine recovery closes the episode and allows a later new failure.
        _inherit_open(db,"g.state IN ('waiting','assigned','uncertain','timed_out','review','blocked') "
                         "AND substr(json_extract(g.payload,'$.reported_at'),1,10) IN (?,?)",days)
        if db.execute('SELECT 1 FROM task_clock WHERE expired_at IS NULL AND deadline<=? LIMIT 1',(now,)).fetchone():
            count=db.execute('UPDATE task_clock SET expired_at=? WHERE expired_at IS NULL AND deadline<=?',
                             (now,now)).rowcount
            logging.info('Whole-task deadline reached for %d gap(s)',count)
        _review_admissions(db,now)
        # Keep the original receipt and unique table reservation for late
        # reconciliation, but never consume an execution seat after expiry.
        # No receipt rewrite: an in-progress stop or poll still owns its CAS.
        expired_rows=db.execute("""SELECT d.id,d.machine,d.gap_id FROM dispatch d
            LEFT JOIN task_clock t ON t.gap_id=d.gap_id
            WHERE (t.deadline<=? OR (
              json_extract(d.receipt,'$.startup_error_id')=json_extract(d.receipt,'$.request_id')
              AND json_extract(d.receipt,'$.session') IS NULL
              AND json_extract(d.receipt,'$.execution_watch') IS NULL))
              AND d.machine!='tracking:'||d.id
              AND json_extract(d.receipt,'$.req.ref')=d.id
              AND COALESCE(json_extract(d.receipt,'$.req.pilot'),0)=0""",(now,)).fetchall()
        for ref,seat,gid in expired_rows:
            if db.execute("UPDATE dispatch SET machine='tracking:'||id WHERE id=? AND machine=?",
                          (ref,seat)).rowcount:
                logging.info('Returned seat=%s for gap=%s; tracking original %s',seat,gid,ref)
        if db.execute("""SELECT 1 FROM gap g JOIN task_clock t ON t.gap_id=g.id
                WHERE g.state='waiting' AND t.deadline<=?
                  AND substr(json_extract(g.payload,'$.reported_at'),1,10) IN (?,?) LIMIT 1""",(now,*days)).fetchone():
            db.execute("""UPDATE gap SET state='timed_out',detail=? WHERE state='waiting'
                AND id IN (SELECT gap_id FROM task_clock WHERE deadline<=?)
                AND substr(json_extract(payload,'$.reported_at'),1,10) IN (?,?)
                AND NOT EXISTS (SELECT 1 FROM dispatch WHERE gap_id=gap.id)""",(REASON,now,*days))
        from timeout_queue import sync
        sync(db,now,days)


def tracking_guards(db,row,req=None):
    """Return exact guards, or None if the caller must wait."""
    import tracking_scope
    return tracking_scope.guards(tracking_scope.snapshot(db),req or tracking_scope.preview(row))


def admission_blocked(key):
    """The same exclusion applies before candidate ranking and inside the reservation lock."""
    return f"""EXISTS(SELECT 1 FROM task_clock WHERE gap_id={key} AND (deadline<=? OR expired_at IS NOT NULL))
        OR EXISTS(SELECT 1 FROM timeout_queue WHERE gap_id={key} AND
        (until_at<=? OR status NOT IN ('ready','running','resolved')))"""


def due(db,gap_id,now):
    return bool(db.execute('SELECT '+admission_blocked('?'),(gap_id,now,gap_id,now)).fetchone()[0])
