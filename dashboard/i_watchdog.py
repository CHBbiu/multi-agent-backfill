"""Detect I queue/lock stalls without mistaking a timeout for a stopped writer."""
import json
import time
import i_dispatch_slots as slots

QUEUE_LIMIT=600
LOCK_LIMIT=1800
FAULTS={
    'i_queue':'接单请求已排队或未取得会话超过 10 分钟，正在跟踪原请求，不重复派单。',
    'i_lock':'生产占用已持续 30 分钟，正在核对锁持有者，原业务锁保留。',
    'i_timeout':'来源作业超过 30 分钟未取得结束结果，正在按原请求追查。',
}


def observe(receipt,queued,save):
    if queued and not receipt.get('queue_since'):
        receipt['queue_since']=time.time()
        save(receipt)
    elif not queued and 'queue_since' in receipt:
        receipt.pop('queue_since')
        save(receipt)


def admission(db,gap_id,blocked,now):
    # Only this gap's first denied admission starts the clock. A real lock is
    # never released from here. Do not change the collection counters.
    db.execute('CREATE TABLE IF NOT EXISTS i_admission_wait(gap_id INTEGER PRIMARY KEY,since REAL)')
    if blocked:
        db.execute('INSERT OR IGNORE INTO i_admission_wait VALUES(?,?)',(gap_id,now))
    else:
        db.execute('DELETE FROM i_admission_wait WHERE gap_id=?',(gap_id,))


def check(db,now,receiver_event):
    faults=set()
    for flight in slots.reservations(db):
        try:
            packet=json.loads(flight['receipt'])
        except (ValueError,TypeError):
            packet=None
        if not isinstance(packet,dict):
            faults.add('stalled')
            continue
        for r in (packet,packet.get('audit') or {}):
            if not isinstance(r,dict) or 'result' in r:
                continue
            since=r.get('queue_since')
            if not since and (r.get('request_id') or r.get('submission_started')) and not r.get('session'):
                since=r.get('submitted_at') or flight['created']
            if isinstance(since,(int,float)) and now-since>=QUEUE_LIMIT:
                faults.add('i_queue')
        if (packet.get('audit_needed') and now-(packet.get('result_at') or flight['created'])>=LOCK_LIMIT):
            faults.add('stalled')
        elif (packet.get('submission_started') and not packet.get('result')
              and packet.get('session') and now-flight['created']>=LOCK_LIMIT and not packet.get('queue_since')):
            faults.add('i_timeout')
    if db.execute("SELECT 1 FROM sqlite_master WHERE name='i_admission_wait'").fetchone() and db.execute(
            """SELECT 1 FROM i_admission_wait a JOIN gap g ON a.gap_id=g.id WHERE
               g.state IN ('waiting','assigned') AND a.since<=? LIMIT 1""",(now-LOCK_LIMIT,)).fetchone():
        faults.add('i_lock')
    if db.execute("""SELECT 1 FROM gap g JOIN history h ON h.rowid=(
                SELECT rowid FROM history WHERE gap_id=g.id ORDER BY ended DESC,rowid DESC LIMIT 1)
                WHERE g.source='rpa_I' AND g.state IN ('waiting','assigned','uncertain')
                AND json_extract(CASE WHEN json_valid(h.evidence) THEN h.evidence END,'$.lock_since')<=? LIMIT 1""",(now-LOCK_LIMIT,)).fetchone():
        faults.add('i_lock')
    if db.execute("""SELECT 1 FROM delivery_followup f JOIN gap g ON f.gap_id=g.id
            JOIN history h ON h.rowid=(SELECT rowid FROM history WHERE gap_id=g.id ORDER BY ended DESC,rowid DESC LIMIT 1)
            WHERE g.source='rpa_I' AND f.status!='cleared'
            AND json_extract(CASE WHEN json_valid(h.evidence) THEN h.evidence END,'$.i_followup_since')<=? LIMIT 1""",
            (now-LOCK_LIMIT,)).fetchone():
        faults.add('i_timeout')
    with db:
        for kind in (*FAULTS,'stalled'):
            if kind in faults:
                receiver_event(db,kind,now)
            else:
                db.execute('DELETE FROM i_receiver_incident WHERE fault=?',(kind,))
