"""Interactive UU queue reader. No command-line parameters authorize a business run."""
import base64
import hashlib
import json
import logging
import os
from pathlib import Path
import sqlite3
import sys
import time

HERE=Path(__file__).resolve().parent
PROJECT=HERE.parent
sys.path.insert(0,str(PROJECT/'.venv/Lib/site-packages'))
sys.path.insert(0,str(PROJECT))
from tools.agent_quota_watch import device_inventory, run_command, terminal_json
import j_uu
import task_budget
from j_uu_source import HOST

EXE=r'D:\uu远程\GameViewer\bin\uuyc-cli.exe'
SCRIPT=HERE/'j_uu_source.py'
STATE=HERE/'runtime/unknown-watch/state.sqlite3'


def target():
    items=device_inventory(EXE)
    matches=[device for device in items if device.get('deviceName','').casefold()==HOST.casefold()]
    if len(matches)!=1 or matches[0].get('isOnline') is not True:
        raise RuntimeError('device')
    device=matches[0]
    result=run_command([EXE,'term','-d',device['deviceId'],'ls','--json'],timeout=20)
    if result.returncode or json.loads(result.stdout[result.stdout.index('{'):]).get('success') is not True:
        raise RuntimeError('terminal')
    return device


def transport(device, packet):
    digest=hashlib.sha256(SCRIPT.read_bytes()).hexdigest()
    encoded=base64.b64encode(json.dumps(packet,ensure_ascii=True).encode('ascii')).decode('ascii')
    # No shell text comes from a ledger, a peer response, or a user-provided path.
    script=r"""
$ErrorActionPreference='Stop'
if($env:COMPUTERNAME -cne 'DESKTOP-TSPRTDC'){throw 'identity'}
$f="$HOME\.agent-peer-bridge\rpa_J_code\uu-SHA.py"
if((Get-FileHash -LiteralPath $f -Algorithm SHA256).Hash -ne 'SHA'){throw 'version'}
$py="$HOME\Desktop\jd-mogujie-rpa-20261110-173225\.venv\Scripts\python.exe"
& $py -B -X utf8 $f 'PACKET'
""".replace('SHA.py',digest+'.py').replace("'SHA'","'"+digest+"'").replace('PACKET',encoded)
    # Keep an in-flight production command alive on J. The next tick reads the
    # durable start/result without holding this interactive worker for 90 minutes.
    return terminal_json(EXE,device,script,timeout=65,keep_pending=packet['action']=='execute',
                         session_prefix='j-uu-')


def snapshot(db,ref=None,*,unanswered=False):
    rows=db.execute("""SELECT d.id,d.machine,d.created,d.receipt,d.phase,g.id as gid,g.attempts,g.state,
            t.deadline,
            EXISTS(SELECT 1 FROM eligible_gap e WHERE e.id=g.id) AS allowed
            FROM dispatch d JOIN gap g ON d.gap_id=g.id LEFT JOIN task_clock t ON t.gap_id=g.id
            WHERE (d.machine='rpa_J' OR d.machine='tracking:'||d.id) AND g.source='rpa_J'
            AND (? IS NULL OR d.id=?) ORDER BY json_extract(d.receipt,'$.j_uu.queued_at')""",(ref,ref))
    for row in rows:
        receipt=json.loads(row['receipt'])
        req=receipt['req']
        u=receipt.get('j_uu',{})
        if (not u.get('pending') or not j_uu.eligible(req) or not receipt.get('guard')
                or row['id']!=req['ref'] or row['phase']!=req['phase'] or receipt.get('result')):
            continue
        if unanswered and j_uu.result_path(row['id'],u['pending']).exists():
            continue
        return row, receipt


def packet_for(db,row,r):
    u=r['j_uu']
    req=r['req']
    action=u['action']
    marker=j_uu.OUT/(req['ref']+'.sent')
    deadline=min(row['deadline'] or float('inf'),req.get('task_deadline') or float('inf'),
                 req.get('episode_until') or float('inf'))
    valid_until=min(u.get('commit_time',u['queued_at'])+120,deadline)
    if not row['deadline'] and not req.get('task_deadline'):
        valid_until=min(valid_until,row['created']+task_budget.ADMISSION_TRACK)
    if action=='execute':
        if marker.exists():
            action='follow'
        else:
            if (row['machine']!='rpa_J' or time.time()>=min(u['queued_at']+90,valid_until)
                    or task_budget.tracking_only(db,row)):
                return None
            if (not u.get('committed') or not (u.get('never_sent') or u.get('not_launched'))
                    or r.get('session') or (r.get('request_id') and not u.get('not_launched'))):
                raise ValueError('authority')
            from unknown_dispatch import latest, overlaps_original_delivery, plan_ok, still_unknown
            from storage import connect
            from unknown_watch import ENV
            from contextlib import closing
            gap=db.execute('SELECT * FROM gap WHERE id=?',(row['gid'],)).fetchone()
            with closing(connect(ENV,readonly=True)) as conn:
                ledger=latest(conn,gap)
                if (not still_unknown(ledger,gap) or not j_uu.permit(req,r,gap,ledger,paused=not row['allowed'],
                        conflict=overlaps_original_delivery(db,gap)) or not plan_ok(conn,ledger,req['previous']['plan'])):
                    return None
            live=snapshot(db,row['id'])
            if (not live or live[0]['machine']!='rpa_J' or live[0]['receipt']!=row['receipt']
                    or live[0]['deadline']!=row['deadline'] or time.time()>=min(u['queued_at']+90,valid_until)):
                return None
            marker.touch(exist_ok=False)
    if action not in ('probe','execute','follow'):
        raise ValueError('operation')
    return dict(req['scope'],ref=req['ref'],baseline=req['baseline_reported'],session=r.get('session'),
                action=action,never_sent=bool(u.get('never_sent')),
                valid_until=valid_until)


def once(db):
    saved=snapshot(db,unanswered=True)
    if not saved:
        return
    row,r=saved
    u=r['j_uu']
    dest=j_uu.result_path(row['id'],u['pending'])
    if dest.exists():
        return
    try:
        device=target()
        current=snapshot(db,row['id'],unanswered=True)
        if not current or current[0]['id']!=row['id'] or current[1]['j_uu']['pending']!=u['pending']:
            return
        payload=packet_for(db,*current)
        if payload is None:
            result=dict(host=HOST,ref=row['id'],action='skipped',block='guard')
        else:
            result=transport(device,payload)
            if result.get('host')!=HOST or result.get('ref')!=row['id']:
                raise ValueError('invalid receipt')
    except Exception as exc:
        result=dict(action='error',error=type(exc).__name__)
        # A failure before the write-ahead marker cannot have launched a command.
        if u['action']=='execute' and not (j_uu.OUT/(row['id']+'.sent')).exists():
            result.update(host=HOST,ref=row['id'],action='skipped',block='unavailable')
    tmp=dest.with_suffix('.tmp')
    tmp.write_text(json.dumps(result,ensure_ascii=False),encoding='utf8')
    os.replace(tmp,dest)
    logging.info('%s %s %s %s', row['id'],u['action'],result.get('action'),result.get('error',''))


def probe_history(device):
    """Only inspect recent closed JD rows. Old samples rotate out of the J log."""
    from contextlib import closing
    from datetime import datetime
    from uuid import uuid4
    from j_uu_source import JD, ROUTES, BJ
    from storage import TASK_DB, connect, query
    from unknown_watch import ENV
    job,account,label=ROUTES[JD][:3]
    now=datetime.now(BJ)
    with closing(connect(ENV,readonly=True)) as conn:
        rows=query(conn,f"""SELECT id,period,state FROM {TASK_DB}.data_availability_status
            WHERE source_type='rpa_J' AND table_name=%s AND job_code=%s
            AND account_id=%s AND account_name=%s AND period_type='day'
            AND period<%s AND reported_at<=%s AND state IN ('READY','EMPTY')
            ORDER BY reported_at DESC,id DESC LIMIT 3""",
            (JD,job,account,label,now.date().isoformat(),now.replace(tzinfo=None)))
    for row in rows:
        packet=dict(ref=uuid4().hex,ledger_id=int(row['id']),table=JD,job_code=job,
                    account_id=account,account_name=label,business_day=str(row['period']),
                    baseline='',action='probe')
        info=transport(device,packet)
        if (info.get('host')==HOST and info.get('ref')==packet['ref'] and info.get('action')=='probe'
                and info.get('source_report') is True and info.get('verified') is True
                and info.get('ledger')==row['state']):
            return dict(info,sample_ledger_id=packet['ledger_id'],sample_day=packet['business_day'])
    raise RuntimeError('UU read-only probe incomplete')


def main():
    j_uu.OUT.mkdir(parents=True,exist_ok=True)
    logging.basicConfig(filename=j_uu.OUT/'worker.log',level=logging.INFO,encoding='utf8',
                        format='%(asctime)s %(levelname)s %(message)s')
    if sys.argv[1:]==['--test']:
        # Exercise the scheduled user's real terminal without loading a write request.
        info=probe_history(target())
        (j_uu.OUT/'probe.json').write_text(json.dumps(info,ensure_ascii=False),encoding='utf8')
        logging.info('Test interactive terminal %s, sample day %s',info['host'],info['sample_day'])
        return
    try:
        with sqlite3.connect(STATE.as_uri()+'?mode=ro',uri=True,timeout=10) as db:
            db.row_factory=sqlite3.Row
            once(db)
    except Exception as exc:
        logging.error('UU worker unavailable: %s',type(exc).__name__)
        raise SystemExit(1)


if __name__=='__main__':
    main()
