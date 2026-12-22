"""Reconcile a withdrawn ledger before the relay's durable send boundary."""
import json
import time
import storage
import task_budget

NOTE='原异常已撤回，派单在发送前停止，未启动采集'
WAIT_NOTE='原上报记录已撤回，未派单，不判定采集结果'


def retire_waiting(db,conn,gap,d):
    """An indexed scan cannot see deleted rows. Recheck by ID outside the write lock."""
    if (gap['state']!='waiting' or gap['attempts'] or gap['notified'] or db.in_transaction
            or conn is d.DEFER_H_RELEASE or d.latest(conn,gap) is not None):
        return False
    with db:
        db.execute('BEGIN IMMEDIATE')
        if d.overlaps_original_delivery(db,gap):
            return False
        return bool(db.execute("""UPDATE gap SET state='recovered',detail=?
             WHERE id=? AND state='waiting' AND ledger=? AND payload=? AND attempts=0 AND notified IS NULL
               AND NOT EXISTS(SELECT 1 FROM history WHERE gap_id=gap.id)
               AND NOT EXISTS(SELECT 1 FROM task_clock WHERE gap_id=gap.id)
               AND NOT EXISTS(SELECT 1 FROM timeout_queue WHERE gap_id=gap.id)
               AND NOT EXISTS(SELECT 1 FROM dispatch_delivery WHERE gap_id=gap.id)
               AND NOT EXISTS(SELECT 1 FROM dispatch WHERE gap_id=gap.id OR
                       scope=lower(substr(gap.tbl,instr(gap.tbl,'.')+1)))
               AND NOT EXISTS(SELECT 1 FROM dispatch d, json_each(d.receipt,'$.req.paired_batch.members') m
                       WHERE json_extract(m.value,'$.id')=gap.id)
               AND NOT EXISTS(SELECT 1 FROM dispatch d JOIN gap leader ON leader.id=d.gap_id
                       WHERE leader.source=gap.source AND leader.tbl=gap.tbl)""",
               (WAIT_NOTE,gap['id'],gap['ledger'],gap['payload'])).rowcount)


def never_sent(p):
    req=p['req']
    return (p.get('launch_pending') is False and p.get('submission_started') is True
            and req.get('phase') in ('execute','repair') and req.get('phase_contract')==3
            and req.get('source','').startswith('rpa_') and req.get('automatic_report_day')
            and not any(req.get(k) for k in ('pilot','delivery','original_ref','temu_owner'))
            and not any(p.get(k) for k in ('request_id','session','execution_watch','observed_end',
                'j_uu','local_started','source_turn','accepted','submitted_at','restatement_pending',
                'receiver_failure','deployment_pending','audit','fallback_needed','late_original',
                'temu_delivery','solution_review','uu_reviewed','failed_audits')))


def retire(db,conn,flight,p,d):
    """No relay call, outstanding business, or open review. Archive the exact hold, never report success."""
    req=p['req']
    result=p.get('result') or {}
    last=p.get('last_i_audit') or p.get('last_h_audit')
    scope=req['scope']
    ref=flight['id']
    if (conn is d.DEFER_H_RELEASE or not never_sent(p) or p!=json.loads(flight['receipt']) or not p.get('guard')
            or flight['phase']!=req['phase'] or ref!=req['ref']
            or req['phase']!='execute' or req.get('previous') or req.get('period_type')!='day'
            or not scope.get('account_id') or len(task_budget.members(flight['gap_id'],p))!=1
            or not p.get('receiver') or p.get('last_expired_audit') or db.in_transaction
            or result and (not p.get('audit_needed') or result!=dict(status='uncertain',reason='原请求可能已提交，按原请求核查'))
            or last and (last.get('read_finished') is not True or not last.get('observed_end')
                or last.get('receiver')!=p['receiver'] or not last.get('request_id') or not last.get('session')
                or not last.get('ref') or last.get('last_answer') or last.get('receiver_failure')
                or task_budget.in_flight(last))):
        return False
    with d.queue_admission(conn),db:
        db.execute('BEGIN IMMEDIATE')
        current=db.execute('SELECT * FROM dispatch WHERE id=?',(ref,)).fetchone()
        g=db.execute('SELECT * FROM gap WHERE id=?',(flight['gap_id'],)).fetchone()
        if (not current or any(current[k]!=flight[k] for k in current.keys()) or not g or g['attempts']
                or g['ledger']!=scope['ledger_id'] or g['state'] not in ('assigned','recovered')
                or g['source']!=req['source'] or g['tbl']!=scope['table'] or g['period']!=scope['business_day']
                or g['notified'] or d.overlaps_original_delivery(db,g)
                or db.execute('SELECT 1 FROM history WHERE gap_id=?',(g['id'],)).fetchone()
                or db.execute('SELECT 1 FROM timeout_probe WHERE source=?',(req['source'],)).fetchone()):
            return False
        with storage.transaction(conn):
            job=d.one(conn,f'SELECT * FROM {d.JOB_TABLE} WHERE id=%s FOR UPDATE',(ref,))
            if (not job or job['id']!=ref or job['job_code']!=scope['job_code']
                    or job['source_type']!=req['source'] or job['table_name']!=scope['table']
                    or str(job['period'])!=g['period'] or job['account_id']!=scope['account_id']
                    or job['account_name']!=scope.get('account_name') or job['worker_id'] or job['started_at']
                    or json.loads(job['native_spec'])!={'period_type':'day'} or d.latest(conn,g) is not None):
                return False
            if job['state']=='AUTO_HELD' and job['active']==1:
                d.release(conn,ref,'AUTO_EXPIRED',NOTE)
            elif not (job['state']=='AUTO_EXPIRED' and job['active'] is None and job['message']==NOTE):
                return False
            now=time.time()
            db.execute("""CREATE TABLE IF NOT EXISTS expired_receipt_archive(
                       ref TEXT PRIMARY KEY,gap_id INTEGER,record TEXT,ended REAL)""")
            db.execute("INSERT INTO expired_receipt_archive VALUES(?,?,?,?)",
                       (ref,g['id'],json.dumps(dict(flight=dict(current),reason=NOTE),ensure_ascii=False),now))
            db.execute("UPDATE gap SET state='recovered',detail=? WHERE id=?",(NOTE,g['id']))
            db.execute("UPDATE timeout_queue SET status='resolved',detail=?,updated=?,original=? WHERE gap_id=?",
                       (NOTE,now,ref,g['id']))
            db.execute('DELETE FROM dispatch WHERE id=?',(ref,))
    return True
