"""C fixed entry. Only one completed day of one shop's product promotion report."""
import hashlib
import json
import math
import os
from pathlib import Path
import re
import sqlite3
import subprocess
import sys
import time
from datetime import date,datetime,timezone,timedelta

ROOT=Path(r'D:\repos\Not-JD\newbrand.data.com')
PROD=Path(r'C:\Users\admin\Desktop\D-DataCollector\D-DataCollector')
PYTHON=ROOT/'.venv/Scripts/python.exe'
EXE=PROD/'collector-center.exe'
STATE=Path(__file__).resolve().parent/'c-promotion-receipts'
TASK='pdd_promotion'
TABLE='pdd_product_promotion_daily_data'
DB='d_root_project_new_brand_db'
BJ=timezone(timedelta(hours=8))
HOST='DESKTOP-HILFQI0'
DENIED=re.compile('download|export_pending|下载|导出|task_running|账号或密码',re.I)


def bj(stamp):
    t=datetime.fromisoformat(str(stamp))
    return t.astimezone(BJ) if t.tzinfo else t.replace(tzinfo=BJ)


def parameters(req):
    now=time.time()
    today=datetime.fromtimestamp(now,BJ).date()
    s=req['scope']
    left=req['i_owner']
    old=req.get('previous') or {}
    last=old.get('result') or {}
    deadline=req['task_deadline']
    day=date.fromisoformat(s['business_day'])
    report=bj(req['baseline_reported'])
    if (os.environ.get('COMPUTERNAME')!=HOST or req['source']!='rpa_C' or req['phase']!='execute'
            or req.get('phase_contract')!=3 or req['period_type']!='day'
            or not re.fullmatch('[0-9a-f]{32}',req['ref']) or left.get('read_only')
            or type(left['ordinary']) is not int or not 1<=left['ordinary']<=3
            or type(deadline) not in (float,int) or not math.isfinite(deadline)
            or not now<deadline<=now+5405 or day>=today or day.isoformat()!=s['business_day']
            or report.timestamp()>now or (today-report.date()).days not in (0,1)
            or report.date().isoformat()!=req['automatic_report_day']
            or s['table']!=TABLE or s['account_id'] is not None
            or type(s['ledger_id']) is not int or s['ledger_id']<=0
            or any(req.get(k) for k in ('delivery','range_batch','paired_batch','d_batch','pilot','timeout_check',
                'shopee_batch','original_ref','_tracking_only','h_recovery','cd_targets'))
            or any(old.get(k) for k in ('confirmed_defect','order_checkpoint','access_final','credential_pause',
                'preflight_repair','repair_attempts','repair_rounds','pending_case','pending_revision','source_finished'))
            or any(last.get(k) for k in ('scheduled_export_pending','previous_export_pending','pending_write',
                'deployment_pending','active_backfill_process','pending_job','delayed_retry','queue_count','queued'))
            or last.get('status') in ('uncertain','queued','running','pending')
            or DENIED.search(str(req.get('reason','')))):
        raise ValueError('unapproved scope')
    identity=re.fullmatch(r'([^\x00-\x1f\[\]]{1,100}) \[([a-zA-Z0-9_-]{1,70})\]',s['account_name'])
    if not identity or identity[1].startswith('-') or identity[2].lower() in ('task','all','unknown'):
        raise ValueError('shop')
    shop,key=identity.groups()
    if s['job_code']!=TASK+'.'+hashlib.sha256((shop+'|'+key).encode()).hexdigest()[:20]:
        raise ValueError('account')
    return ['--shop-name',shop,'--stat-date',s['business_day'],'--report','promotion']


def same(req,row):
    s=req['scope']
    return (row and row['id']==s['ledger_id'] and row['period_type']=='day'
            and row['source_type']=='rpa_C' and row['table_name']==TABLE
            and row['job_code']==s['job_code'] and row['account_name']==s['account_name']
            and row['account_id'] is None and str(row['period'])==s['business_day'])


def approved_reason(req,reason):
    # The receiver deliberately sends no free-form failure text. Re-read it on C.
    text=str(reason or '')
    return not DENIED.search(text) and ('reason' not in req or text[:350]==req['reason'])


def still_reserved(req,row,job):
    s=req['scope']
    return (same(req,row) and row['state']=='UNKNOWN'
            and bj(row['reported_at'])==bj(req['baseline_reported'])
            and approved_reason(req,row.get('reason'))
            and job and job['id']==req['ref'] and job['state']=='AUTO_HELD' and job['active']==1
            and job['table_name']==TABLE and job['source_type']=='rpa_C'
            and job['job_code']==s['job_code'] and str(job['period'])==s['business_day']
            and job['account_name']==s['account_name'] and job['account_id']==-s['ledger_id']
            and not job.get('worker_id') and not job.get('started_at')
            and json.loads(job['native_spec'])=={'period_type':'day'})


def can_start(req,row,job,count):
    return count==0 and still_reserved(req,row,job)


def wait(req,reason):
    return dict(ref=req.get('ref'),status='wait',started=False,confirmed_not_started=True,
                observation_only=True,production_unchanged=True,repair_used=False,reason=reason)


def uncertain(req):
    return dict(ref=req['ref'],status='uncertain',reason='原任务执行结果或验收证据不完整，仅查原请求')


def exact(req,events,rid,count):
    s=req['scope']
    name,key=s['account_name'][:-1].rsplit(' [',1)
    if len(events)!=1:
        return False
    e=events[0]
    return (e.get('task_id')==TASK and e.get('table')==TABLE and e.get('job')==s['job_code']
            and str(e.get('period'))==s['business_day'] and e.get('shop')==name
            and str(e.get('account_key'))==key and e.get('run_id')==rid
            and type(e.get('count')) is int and e['count']==count
            and e.get('state')==('READY' if count>0 else 'EMPTY'))


def replay(req,bridge,rid,count):
    """Prevent job/day replay from including another table, even inside our fresh outbox."""
    from unittest.mock import patch
    s=req['scope']
    flush=bridge.flush
    def checked(*args,**kwargs):
        pending=[json.loads(r[0]) for r in bridge.local.execute('SELECT payload FROM outbox WHERE sent=0')]
        if time.time()>=req['task_deadline'] or not exact(req,pending,rid,count):
            raise ValueError('refusing unrelated or incomplete source evidence')
        return flush(*args,**kwargs)
    with patch.object(bridge,'flush',side_effect=checked):
        bridge.replay_scope(TASK,s['job_code'],s['business_day'])


def finish(req,row,count,events,run):
    s=req['scope']
    rid=run.get('run_id')
    if (not same(req,row) or not rid or run.get('task_id')!=TASK or not run.get('finished_at')
            or run.get('status')!='success' or run.get('exit_code')!=0 or row['state'] not in ('READY','EMPTY')
            or not bj(req['baseline_reported'])<bj(row['reported_at'])<=datetime.fromtimestamp(time.time(),BJ)
            or row['rows_count']!=count or (row['state']=='EMPTY')!=(count==0)
            or str(row.get('reason') or '').split(';')[0]!='run_id='+rid
            or not exact(req,events,rid,count)):
        return uncertain(req)
    plan=dict(database=DB,table=TABLE,date_column='stat_date',account_column='shop_name',
              account_value=s['account_name'].rsplit(' [',1)[0],entry='collector_center.executor.execute_task',
              locking='pdd.lock')
    return dict(ref=req['ref'],source_type='rpa_C',**s,status='completed' if count else 'empty',
                availability=row['state'],started=True,run_id=rid,terminal=True,round_finished=True,
                activity='backfill',repair_used=False,full_scope_verified=True,quiescent=True,
                rows_count=count,plan=plan,platform_empty=not count,
                evidence=dict(source_receipt=row['state'],ledger_state=row['state'],rows_before=0,
                              rows_after=count,reported_at=str(row['reported_at']),finished_at=str(run['finished_at'])),
                reason='原表、来源回执和台账已按店铺与日期核实')


def execute(req):
    try:
        parameters(req)
    except (KeyError,TypeError,ValueError,AttributeError,OverflowError):
        return wait(req,'超出单店单日商品推广入口或原单尚待核实，未启动')
    folder=STATE/req['ref']
    try:
        folder.mkdir(parents=True,exist_ok=False)
    except FileExistsError:
        return cached(req,folder)
    if not all(f.is_file() for f in (PYTHON,EXE,ROOT/'collector_center/executor.py',
                                       ROOT/'collector_center/availability_bridge.py')):
        return wait(req,'采集器或解释器路径未确认，未启动')
    try:
        (folder/'request.json').write_text(json.dumps(req,ensure_ascii=False),encoding='utf-8')
        process=subprocess.Popen([str(PYTHON),'-B','-I','-X','utf8',str(Path(__file__).resolve()),req['ref']],
                    cwd=ROOT,stdin=subprocess.DEVNULL,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,
                    creationflags=getattr(subprocess,'CREATE_NO_WINDOW',0))
    except OSError:
        return wait(req,'未建立采集子进程')
    try:
        process.wait(timeout=max(0,req['task_deadline']-time.time()))
    except subprocess.TimeoutExpired:
        # The controller retains the original request. Never terminate a production worker.
        return uncertain(req)
    return cached(req,folder)


def cached(req,folder):
    try:
        if req==json.loads((folder/'request.json').read_text(encoding='utf-8')):
            value=json.loads((folder/'result.json').read_text(encoding='utf-8'))
            if value.get('ref')==req['ref']:
                return value
    except (OSError,ValueError,AttributeError):
        pass
    return uncertain(req)


def write_result(folder,value):
    draft=folder/'result.tmp'
    draft.write_text(json.dumps(value,ensure_ascii=False,default=str),encoding='utf-8')
    draft.replace(folder/'result.json')


def snapshot(req):
    """Read through the production project's account. Never write a result directly."""
    import pymysql
    import yaml
    cfg=yaml.safe_load((PROD/'config/config.yaml').read_text('utf-8'))['prod']['new_brand_d_project_mysql']
    with pymysql.connect(host=cfg['host'],port=int(cfg['port']),user=cfg['user'],password=cfg['password'],
                         connect_timeout=5,read_timeout=10,write_timeout=10,charset='utf8mb4',
                         cursorclass=pymysql.cursors.DictCursor) as db,db.cursor() as cur:
        cur.execute('START TRANSACTION READ ONLY')
        s=req['scope']
        cur.execute("""SELECT id,source_type,job_code,table_name,account_id,account_name,
                         period_type,period,state,rows_count,reported_at,reason
                       FROM d_root_project_task_db.data_availability_status WHERE id=%s""",(s['ledger_id'],))
        row=cur.fetchone()
        cur.execute("""SELECT id,source_type,job_code,table_name,account_id,account_name,
                         period,state,active,native_spec,worker_id,started_at
                       FROM d_root_project_task_db.availability_backfill_job WHERE id=%s""",(req['ref'],))
        job=cur.fetchone()
        cur.execute("""SELECT id FROM d_root_project_task_db.availability_backfill_job
            WHERE active=1 AND id<>%s AND (table_name=%s OR
              (source_type='rpa_C' AND job_code LIKE 'pdd%%')) LIMIT 1""",(req['ref'],TABLE))
        if cur.fetchone():
            job=None
        cur.execute("""SELECT COUNT(*) n FROM d_root_project_new_brand_db.pdd_product_promotion_daily_data
                      WHERE shop_name=%s AND stat_date=%s""",
                    (s['account_name'].rsplit(' [',1)[0],s['business_day']))
        return row,job,cur.fetchone()['n']


def busy():
    import psutil
    if (PROD/'data/pdd.lock').exists():
        return True
    for proc in psutil.process_iter(['name','cmdline']):
        if (proc.info['name'] or '').lower() not in ('python.exe','pythonw.exe','collector-center.exe'):
            continue
        cmd=' '.join(proc.info['cmdline'] or []).lower()
        if 'worker' in cmd and 'pdd_' in cmd:
            return True
    return False


def worker(req,folder):
    args=parameters(req)
    row,job,count=snapshot(req)
    if not can_start(req,row,job,count):
        return wait(req,'台账、原表或原请求占用已改变，未启动')
    if busy():
        return wait(req,'拼多多生产锁或原采集程序仍在使用，未启动')
    return collect(req,folder,args)


def schedule_open(req,folder,args):
    from collector_center.availability_repair import Target
    from collector_center.rpa_c_repair_backend import MachineBackend
    s=req['scope']
    day=s['business_day']
    target=Target(task=TASK,job=s['job_code'],tables=(TABLE,),shop=args[1])
    backend=MachineBackend(day,folder/'guard')
    return backend.guard(target,day) is None


def collect(req,folder,args):
    """Use the existing executor's live mutex and the deployed worker. Isolate only run history."""
    from contextlib import closing
    from unittest.mock import patch
    from collector_center.availability_bridge import Bridge
    from collector_center.executor import execute_task
    s=req['scope']
    logs=folder/'logs'
    logs.mkdir()
    bridge=Bridge(folder)
    try:
        bridge.export_root=PROD/'data'
        shops=[shop for shop in bridge._catalogs[TASK] if shop['shop_name']==args[1]]
        if len(shops)!=1:
            return wait(req,'本地采集目录无法唯一确定店铺，未启动')
        key=shops[0].get('mall_id') or shops[0].get('state_dir_name') or args[1]
        if s['account_name']!=args[1]+' ['+str(key)+']':
            return wait(req,'原账号目录与请求不匹配，未启动')
        if not schedule_open(req,folder,args):
            return wait(req,'原调度检查未通过，未启动')
        row,job,count=snapshot(req)
        if not can_start(req,row,job,count) or busy() or time.time()>=req['task_deadline']:
            return wait(req,'台账、资源或原截止时间已变化，未启动')
        def deployed(task,argv):
            if task!=TASK or list(argv)!=parameters(req):
                raise ValueError('wrong collector')
            return [str(EXE),'worker',TASK,*args]
        (folder/'started').touch(exist_ok=False)
        with patch('collector_center.history.data_dir',return_value=folder), \
             patch('collector_center.executor.logs_dir',return_value=logs), \
             patch('collector_center.executor._worker_command',side_effect=deployed):
            result=execute_task(TASK,args)
        if (result.get('status')=='failed' and result.get('error')=='资源正在被其他任务使用: pdd'):
            return wait(req,'生产锁仍在使用，原执行器未启动采集')
        archive=folder/'collector.sqlite'
        with closing(sqlite3.connect(archive.as_uri()+'?mode=ro',uri=True)) as history:
            history.row_factory=sqlite3.Row
            run=history.execute("""SELECT run_id,task_id,status,exit_code,finished_at FROM task_runs
                                  WHERE run_id=? AND task_id=?""",(result['run_id'],TASK)).fetchone()
            if (not run or not run['finished_at'] or run['exit_code']!=0 or run['status']!='success'
                    or result.get('status')!='success'):
                return uncertain(req)
            proof=dict(run)
        if time.time()>=req['task_deadline']:
            return uncertain(req)
        current,job,count=snapshot(req)
        if not still_reserved(req,current,job):
            return uncertain(req)
        replay(req,bridge,proof['run_id'],count)
        events=[json.loads(r[0]) for r in bridge.local.execute('SELECT payload FROM outbox WHERE sent=1')]
        row,_,count=snapshot(req)
        return finish(req,row,count,events,proof)
    finally:
        bridge.local.close()


def main(ref):
    if (not re.fullmatch('[a-f0-9]{32}',ref) or os.environ.get('COMPUTERNAME')!=HOST
            or Path(sys.executable).resolve()!=PYTHON.resolve()):
        return
    folder=STATE/ref
    req=json.loads((folder/'request.json').read_text(encoding='utf-8'))
    if req.get('ref')!=ref:
        return
    (folder/'claimed').touch(exist_ok=False)
    os.environ.update(ENV='prod',D_COLLECTOR_DATA_DIR=str(PROD/'data'),D_COLLECTOR_CONFIG_DIR=str(PROD/'config'))
    sys.path.insert(0,str(ROOT))
    try:
        result=worker(req,folder)
    except Exception:
        result=uncertain(req) if (folder/'started').exists() else wait(req,'原入口检查未通过，未启动')
    write_result(folder,result)


if __name__=='__main__' and len(sys.argv)==2:
    main(sys.argv[1])
