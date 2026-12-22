"""Reconcile I and G's scoped, terminal source runs without changing the business ledger."""
import json
import time
from uuid import uuid4


def match(record, row):
    if not isinstance(record,dict) or row.get('source_type') not in ('rpa_I','rpa_G'):
        return False
    ids=record.get('ledger_ids')
    rid=record.get('run_id')
    return (record.get('kind')=='backfill' and record.get('phase') in ('execute','repair')
            and isinstance(rid,str) and rid.strip()==rid and 0<len(rid)<=160
            and record.get('started') is True and record.get('terminal') is True
            and record.get('status') in ('completed','failed')
            and record.get('source_type',row['source_type'])==row['source_type']
            and not record.get('observation_only') and not record.get('scheduled')
            and (record['phase']!='repair' or
                 (isinstance(record.get('change_id'),str) and bool(record['change_id'].strip())))
            and isinstance(record.get('evidence'),str) and bool(record['evidence'].strip())
            and record.get('job_code')==row['job_code'] and row.get('account_id') is not None
            and str(record.get('account_id'))==str(row['account_id'])
            and record.get('business_day')==str(row['period'])
            and record.get('report_day')==str(row['reported_at'])[:10]
            and isinstance(ids,list) and all(type(i) is int for i in ids) and row['id'] in ids)


def known(db,gap_id):
    result={}
    for h in db.execute("SELECT phase,evidence FROM history WHERE gap_id=? ORDER BY ended,rowid",(gap_id,)):
        info=json.loads(h['evidence'])
        for rec in info.get('source_runs_detail',[]):
            result[rec['run_id']]=rec['phase']
        result.update(info.get('source_runs') or {})
        r=info.get('result') or {}
        if (h['phase'] in ('execute','repair') and r.get('run_id') and
                (r.get('terminal') or r.get('round_finished')) and r.get('status') in ('failed','completed','empty')):
            result[r['run_id']]=h['phase']
    return result


def checked(db,gap,records,new_terminal_runs,now,current=None):
    """Counts come from real run IDs. A total or a historical reason is not an attempt."""
    row=json.loads(gap['payload'])
    existing=known(db,gap['id'])
    runs={}
    if not isinstance(records,list):
        raise ValueError('Missing run list')
    for rec in records:
        if not match(rec,row):
            raise ValueError('Unconfirmed or out-of-scope run')
        rid=rec['run_id']
        if (existing.get(rid,rec['phase'])!=rec['phase'] or
                (rid in runs and runs[rid]!=rec)):
            raise ValueError('Inconsistent run history')
        if rid!=current:
            runs[rid]=rec
    return new_terminal_runs(db,gap,runs,now)


def shared(db,gap):
    """A sibling run is applicable only if its evidence explicitly names both ledgers."""
    row=json.loads(gap['payload'])
    if row.get('account_id') is None or gap['source'] not in ('rpa_I','rpa_G'):
        return []
    found={}
    for other in db.execute("""SELECT g.ledger,g.payload,h.evidence FROM gap g
              JOIN history h ON h.gap_id=g.id
              WHERE g.source=? AND g.period=? AND g.ledger<>?
              AND json_extract(g.payload,'$.job_code')=?
              AND json_extract(g.payload,'$.account_id')=?
              AND substr(json_extract(g.payload,'$.reported_at'),1,10)=?
              AND json_type(h.evidence,'$.source_runs_detail')='array'""",
              (gap['source'],gap['period'],gap['ledger'],row['job_code'],row['account_id'],str(row['reported_at'])[:10])):
        for rec in json.loads(other['evidence'])['source_runs_detail']:
            if match(rec,row) and match(rec,json.loads(other['payload'])):
                found[rec['run_id']]=rec
    return list(found.values())


def reconcile(db,gap,records,*,new_terminal_runs,used_repairs,now=None,active_ref=None,hold=''):
    """Append only new receipts. Multiple tables may reference one physical run."""
    now=time.time() if now is None else now
    if gap['source'] not in ('rpa_I','rpa_G') or not isinstance(records,list) or not records:
        raise ValueError('Missing source evidence')
    with db:
        db.execute('BEGIN IMMEDIATE')
        g=db.execute('SELECT * FROM gap WHERE id=?',(gap['id'],)).fetchone()
        if (not g or g['payload']!=gap['payload'] or g['attempts']!=gap['attempts']
                or db.execute('SELECT 1 FROM dispatch WHERE gap_id=? AND id<>?',(g['id'],active_ref or '')).fetchone()
                or db.execute('SELECT 1 FROM gap WHERE ledger=? AND id>?',(g['ledger'],g['id'])).fetchone()):
            raise ValueError('Gap changed or in flight')
        prior=db.execute('SELECT evidence FROM history WHERE gap_id=? ORDER BY ended DESC,rowid DESC LIMIT 1',
                         (g['id'],)).fetchone()
        info=json.loads(prior[0]) if prior else {}
        fresh=checked(db,g,records,new_terminal_runs,now)
        if not fresh:
            return 0
        repairs=used_repairs(g,info)+sum(r['phase']=='repair' for r in fresh.values())
        attempts=g['attempts']+len(fresh)
        info.update(i_owner=True,repair_attempts=repairs,counted_backfill_ids=list(fresh),
                    source_runs_detail=list(fresh.values()),
                    result=dict(status='audited',observation_only=True,runs=list(fresh.values()),
                                reason=hold or '已核对来源实际作业，未重新执行'))
        info.pop('i_release',None)
        info.pop('source_turn',None)
        if hold:
            info['source_hold']=hold
        db.execute('INSERT INTO history VALUES(?,?,?,?,?)',
                   (uuid4().hex,g['id'],'source_reconcile',json.dumps(info,ensure_ascii=False),now))
        db.execute("""UPDATE gap SET attempts=?,
            state=CASE WHEN ?<>'' AND state='waiting' THEN 'review' ELSE state END,
            detail=CASE WHEN ?<>'' THEN ? ELSE detail END WHERE id=?""",
            (attempts,hold,hold,hold,g['id']))
        return len(fresh)
