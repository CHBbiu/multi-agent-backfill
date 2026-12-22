"""D receiver. Only the production WIS.VN creator-order launcher is allowed."""
import json
import math
import os
from pathlib import Path
import re
import subprocess
import sys
import time
from datetime import date, datetime, timedelta, timezone


ROOT = Path(r'D:\oversea.data.collector')
RPA = Path(r'D:\project\d_project_rpa')
PYTHON = RPA / '.venv/Scripts/python.exe'
LAUNCHER = ROOT / 'scripts/tiktok_vn_partner_launcher.py'
TASK = 'sync_tiktok_creator_orders_financial'
JOB = 'five_rpa:tiktok_creator'
TABLE = 'tiktok_shop_creator_order_detail_daily'
STATE = Path(__file__).resolve().parent / 'creator-receipts'
BJ = timezone(timedelta(hours=8))
VN = timezone(timedelta(hours=7))


def beijing(text):
    stamp = datetime.fromisoformat(text)
    return stamp.astimezone(BJ) if stamp.tzinfo else stamp.replace(tzinfo=BJ)


def targets(req):
    """Check the primary target, every batch member and the admission deadline."""
    now = time.time()
    s, budget = req['scope'], req['h_owner']
    deadline = req['task_deadline']
    if (os.environ.get('COMPUTERNAME') != 'DESKTOP-EEOIIBE'
            or req.get('phase_contract') != 3 or req.get('previous')
            or not re.fullmatch('[a-f0-9]{32}', req['ref'])
            or req['source'] != 'rpa_D' or req['phase'] != 'execute' or req['period_type'] != 'day'
            or type(budget['ordinary']) is not int or not 1 <= budget['ordinary'] <= 3
            or budget.get('read_only') or any(req.get(k) for k in (
                'delivery', '_tracking_only', 'timeout_check', 'shopee_batch', 'range_batch', 'paired_batch'))
            or not (req.get('d_collection') == 'vn_desktop'
                    or req.get('d_exclusive') is True and not req.get('d_collection'))
            or type(deadline) not in (float,int) or not math.isfinite(deadline)
            or not now < deadline <= now + 5405
            or s['job_code'] != JOB or s['table'] != TABLE
            or str(s['account_id']) != '-2' or s['account_name'] != 'WIS.VN'):
        raise ValueError('scope')
    primary = dict(ledger_id=s['ledger_id'], business_day=s['business_day'],
                   baseline_reported=req['baseline_reported'])
    rows = req.get('cd_targets', [primary])
    if not isinstance(rows, list) or len(rows) not in (1,2):
        raise ValueError('targets')
    days, ledgers = [], set()
    for row in rows:
        stamp = beijing(row['baseline_reported'])
        day = date.fromisoformat(row['business_day'])
        if (type(row['ledger_id']) is not int or row['ledger_id'] <= 0
                or stamp.timestamp() > now
                or (datetime.fromtimestamp(now,BJ).date() - stamp.date()).days not in (0,1)
                or stamp.date().isoformat() != req['automatic_report_day']
                or day.isoformat() != row['business_day']
                or not 0 <= (datetime.fromtimestamp(now,VN).date() - day).days < 90):
            raise ValueError('target')
        days.append(day)
        ledgers.add(row['ledger_id'])
    if not any(all(row[k] == v for k,v in primary.items()) for row in rows):
        raise ValueError('primary mismatch')
    batch = req.get('d_batch')
    if batch is not None:
        if (batch['route'] != JOB or batch['rolling'] is not True
                or len(batch['members']) != 2 or len(ledgers) != 2
                or set(batch['members'].values()) != ledgers
                or (max(days) - min(days)).days != 1
                or batch['start'] != min(days).isoformat() or batch['end'] != max(days).isoformat()):
            raise ValueError('batch')
    elif len(rows) != 1:
        raise ValueError('unexpected batch')
    return rows


def command(req):
    argv = [str(PYTHON), '-B', '-X', 'utf8', str(LAUNCHER), TASK,
            '--browser-batch-root', str(ROOT), '--shop', 'WIS.VN']
    if not req.get('d_batch'):
        argv += ['--date',req['scope']['business_day']]
    return argv


def wait(req,reason):
    return dict(ref=req.get('ref'),status='wait',started=False,observation_only=True,
                confirmed_not_started=True,reason=reason)


def uncertain(req,reason):
    return dict(ref=req['ref'], status='uncertain', reason=reason)


def ledger_matches(rows, data, finished=False):
    if len(data) != len(rows):
        return False
    for target, item in zip(rows,data):
        if (target['ledger_id'] != item['id'] or target['business_day'] != item['period']):
            return False
        baseline = beijing(target['baseline_reported'])
        stamp = beijing(item['reported_at'])
        if not finished:
            if item['state'] != 'UNKNOWN' or stamp != baseline:
                return False
        elif (stamp <= baseline or item['state'] not in ('READY','EMPTY')
              or type(item['actual']) is not int or item['actual'] != item['rows_count']
              or item['actual'] < 0 or (item['state'] == 'EMPTY' and item['actual'] != 0)):
            return False
    return True


def held(req, jobs):
    if len(jobs)!=1:
        return False
    j = jobs[0]
    spec = {'period_type':'day'}
    if b := req.get('d_batch'):
        spec.update(rolling_start=b['start'],rolling_end=b['end'])
    return (j['id']==req['ref'] and j['state']=='AUTO_HELD' and j['active']==1
            and j['source_type']=='rpa_D' and j['job_code']==JOB and j['table_name']==TABLE
            and str(j['period'])==req['scope']['business_day']
            and j['account_id']==-2 and j['account_name']=='WIS.VN' and j['shop_code']=='-2'
            and j['message']=='已安排执行，等待生产启动证据'
            and j['started_at'] is None and j['worker_id'] is None
            and json.loads(j['native_spec'])==spec)


def execute(req):
    try:
        rows = targets(req)
    except (KeyError,TypeError,ValueError,AttributeError,OverflowError):
        return wait(req,'与原授权范围或有效期不符，未启动')
    folder = STATE / req['ref']
    if folder.exists():
        return uncertain(req,'已登记过此请求，仅追查原作业')
    try:
        if reason := conflict(req):
            return wait(req,reason)
        if not ledger_matches(rows,inspect_source(rows,claim=req)):
            return wait(req,'上报记录或原单预留已变化，未重复执行')
        if busy():
            return wait(req,'WIS.VN 档案或桌面已被占用')
        targets(req)
        now = time.time()
        last = datetime.fromtimestamp(now,VN).date()
        folder.mkdir(parents=True,exist_ok=False)
    except FileExistsError:
        return uncertain(req,'同一请求已被接收，未重复执行')
    except Exception:
        return wait(req,'未确认本机环境、锁和台账，未启动')
    try:
        proc = launch(req,folder)
        (folder/'started.json').write_text(json.dumps(dict(ref=req['ref'],pid=proc.pid,at=now,
            deadline=req['task_deadline'],targets=rows)),encoding='utf8')
        code = proc.wait(timeout=max(0,req['task_deadline']-time.time()))
        (folder/'exit.txt').write_text(str(code),encoding='ascii')
        job_id, ok, published = outcome(folder,now,rows,code)
        after = inspect_source(rows,job_id,ok)
        if not ok:
            return dict(ref=req['ref'],status='failed',run_id=job_id,started=True,terminal=True,
                        activity='backfill',reason='WIS.VN 采集作业明确失败，尚未补齐')
        if not ledger_matches(rows,after,True) or any(published[r['period']] != r['actual'] for r in after):
            return uncertain(req,'需核对原作业、逐日记录和台账，未重复执行')
        begin = last - timedelta(days=89)
        if len(rows)==1:
            begin = last = date.fromisoformat(rows[0]['business_day'])
        days = sorted(set(day for r in after for day in (r.get('accounting_days') or [r['period']])))
        return dict(ref=req['ref'],status='completed',started=True,terminal=True,round_finished=True,
                    activity='backfill',task_completed=True,run_id=job_id,rows_count=sum(r['actual'] for r in after),
                    daily_results=[dict(ledger_id=r['id'],business_day=r['period'],state=r['state'],
                                        rows_count=r['actual']) for r in after],
                    window_start=begin.isoformat(),window_end=last.isoformat(),affected_business_dates=days,
                    plan=dict(database='d_root_project_voyager_db',table=TABLE,date_column='time_created'),
                    reason='WIS.VN 目标日期的本次采集、入库和台账均已核实')
    except subprocess.TimeoutExpired:
        return uncertain(req,'已到期，仅追查已登记的原作业，不强停采集或解锁')
    except Exception:
        return uncertain(req,'尚未取得完整可核对的原作业回执，禁止重派')


def launch(req,folder):
    # Give the original launcher its own log. A receiver timeout must not close
    # its output pipe, kill its child or release locks held by the business job.
    with (folder/'launcher.log').open('xb') as out:
        return subprocess.Popen(command(req),cwd=RPA,stdin=subprocess.DEVNULL,
             stdout=out,stderr=subprocess.STDOUT,creationflags=subprocess.CREATE_NEW_PROCESS_GROUP)


def inspect_source(rows,run_id=None,ok=False,claim=None):
    r = subprocess.run([str(ROOT/'.venv/Scripts/python.exe'),'-I','-B','-X','utf8',
                        str(Path(__file__).resolve()),'--inspect'],cwd=ROOT,
                       input=json.dumps([rows,run_id,ok,claim]),text=True,encoding='utf8',
                       capture_output=True,timeout=30,check=True)
    return json.loads(r.stdout.splitlines()[-1])


def read_db(rows,run_id,ok,claim):
    # This read-only helper runs under the production project's own interpreter.
    sys.path.insert(0,str(ROOT))
    from service.data_availability import task_engine,business_read_engine
    from sqlalchemy import text
    output = []
    with task_engine().connect() as c:
        c.execute(text('START TRANSACTION READ ONLY'))
        if claim:
            jobs = c.execute(text("""SELECT id,source_type,job_code,table_name,account_id,account_name,
                      shop_code,period,state,active,worker_id,started_at,native_spec,message
                      FROM d_root_project_task_db.availability_backfill_job
                      WHERE active=1 AND (id=:ref OR
                       (source_type='rpa_D' AND account_id=-2 AND
                        (job_code='five_rpa:tiktok_creator' OR
                         table_name='tiktok_shop_creator_order_detail_daily')))"""),
                     dict(ref=claim['ref'])).mappings().all()
            if not held(claim,jobs):
                return []
        for target in rows:
            row = c.execute(text("""SELECT id,period,reported_at,state,rows_count
                FROM d_root_project_task_db.data_availability_status
                WHERE source_type='rpa_D' AND job_code='five_rpa:tiktok_creator'
                AND account_id=-2 AND account_name='WIS.VN' AND period_type='day'
                AND table_name='tiktok_shop_creator_order_detail_daily' AND period=:day
                ORDER BY reported_at DESC,id DESC LIMIT 1"""),dict(day=target['business_day'])).mappings().one()
            output.append(dict(row))
    if run_id:
        with business_read_engine().connect() as c:
            c.execute(text('START TRANSACTION READ ONLY'))
            task = c.execute(text("""SELECT shop_id, status,export_rows,imported_rows
                 FROM d_root_project_voyager_db.tiktok_shop_creator_order_rpa_run
                 WHERE run_id=:run AND shop_name='WIS.VN'"""),dict(run=run_id)).mappings().one()
            if not ok:
                if task['status'] != 'failed':
                    raise ValueError('no proof of failure')
                return output
            if (task['shop_id'] != '7495805375576902554' or task['status'] not in ('exported','zero_orders')
                    or task['export_rows'] is None or task['export_rows'] != task['imported_rows']):
                raise ValueError('incomplete import')
            for r in output:
                daily = c.execute(text("""SELECT DATE(time_created), COUNT(*)
                   FROM d_root_project_voyager_db.tiktok_shop_creator_order_detail_daily
                   WHERE shop_name='WIS.VN' AND shop_id='7495805375576902554'
                   AND order_local_date=:day GROUP BY DATE(time_created)"""),dict(day=r['period'])).all()
                r.update(actual=sum(n for day,n in daily),accounting_days=[day.isoformat() for day,n in daily])
    return output


def locked(name):
    # Open only an existing mutex. Never acquire it or release somebody else's.
    import ctypes
    from ctypes import wintypes
    api = ctypes.WinDLL('kernel32',use_last_error=True)
    api.OpenMutexW.argtypes = [wintypes.DWORD,wintypes.BOOL,wintypes.LPCWSTR]
    api.OpenMutexW.restype = wintypes.HANDLE
    api.CloseHandle.argtypes = [wintypes.HANDLE]
    handle = api.OpenMutexW(0x100000,False,'Local\\'+name)
    if not handle:
        return ctypes.get_last_error() != 2
    api.CloseHandle(handle)
    return True


def busy():
    return locked('OverseasZiniaoStore.27186039876916') or locked('OverseasLocalCollectorRun')


def schedule():
    script = r"""
$ErrorActionPreference='Stop'
$pattern='^(Overseas(TiktokVnLive|TiktokVnFinance|TiktokLiveVideoDetail|VnDailyCollector|Fastmoss|Shopee|Temu|WesternDailyCollector|TiktokCreatorChat|TiktokSampleProgress|TiktokTargetInvitation)|RPA-(tiktok_affiliate_creator_desktop_job|sync_tiktok_creator_orders_financial))'
$tasks=@(Get-ScheduledTask | Where-Object {$_.TaskName -match $pattern -and $_.State -ne 'Disabled'})
$jobs=@($tasks | Get-ScheduledTaskInfo | Where-Object {$_.NextRunTime -and $_.NextRunTime.Year -gt 2000} | Sort-Object NextRunTime)
$same=@(Get-CimInstance Win32_Process | Where-Object {$_.Name -match '^pythonw?\.exe$' -and $_.CommandLine -match 'tiktok_vn_partner_launcher|sync_tiktok_creator_orders_financial|tiktok_vn_creator_browser_child'})
if(!$jobs.Count -or !($tasks.TaskName -contains 'RPA-sync_tiktok_creator_orders_financial')){throw 'unknown schedule'}
@{active=[bool]($same.Count -or @($tasks|Where-Object {$_.State -in 'Running','Queued'}).Count);seconds=($jobs[0].NextRunTime-(Get-Date)).TotalSeconds}|ConvertTo-Json -Compress
"""
    r = subprocess.run([r'C:\Windows\System32\WindowsPowerShell\v1.0\powershell.exe',
        '-NoProfile','-NonInteractive','-Command',script],text=True,capture_output=True,
        encoding='utf8',errors='replace',check=True,timeout=25)
    return json.loads(r.stdout)


def conflict(req):
    info = schedule()
    now = time.time()
    # Three recent successful full WIS.VN windows took 151–156 seconds.
    # Reserve two such intervals plus cleanup. This is not a forced stop.
    need = 360
    if (info['active'] or info['seconds'] < need or req['task_deadline']-now < need
            or datetime.fromtimestamp(now,VN).date()!=datetime.fromtimestamp(now+need,VN).date()):
        return '原定时作业在途或距下一次共用资源不足六分钟'
    if busy():
        return 'WIS.VN 档案或桌面正在占用'
    return None


def objects(path):
    # Both the launcher and its worker may interleave plain text and JSON.
    text = path.read_text(encoding='utf-8-sig',errors='replace')
    decoder = json.JSONDecoder()
    pos = 0
    while (at:=text.find('{',pos)) >= 0:
        try:
            val,pos = decoder.raw_decode(text,at)
        except ValueError:
            pos = at+1
            continue
        yield val


def outcome(folder,now,rows,code):
    header, = [v for v in objects(folder/'launcher.log') if v.get('job') == TASK and 'log' in v]
    path = Path(header['log']).resolve()
    if (header['shop']!='WIS.VN' or header.get('check_only') or code!=header['exit_code']
            or path.parent != (RPA/'deployment/logs'/TASK).resolve()
            or not re.fullmatch(r'\d{8}-\d{6}-\d+\.log',path.name) or path.stat().st_mtime < now-2):
        raise ValueError('unverified launcher log')
    result, = [v for v in objects(path) if 'run_id' in v and 'shop_complete' in v]
    run_id = result['run_id']
    if (result['shop']!='WIS.VN' or not re.fullmatch(r'[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}',run_id)
            or header.get('run_id') not in (None,run_id)):
        raise ValueError('invalid run identity')
    if code and result['shop_complete'] is False and result['rpa_exit_code'] != 0:
        return run_id, False, {}
    report = header['availability_reporting']
    if (code or result['shop_complete'] is not True or result['rpa_exit_code'] != 0
            or report['pending']!=0 or any(r['account_name']!='WIS.VN' for r in report['rows'])):
        raise ValueError('unfinished production job')
    published = {}
    for target in rows:
        row, = [r for r in report['rows'] if r['period']==target['business_day']]
        if row['state'] not in ('READY','EMPTY') or type(row['rows_count']) is not int:
            raise ValueError('missing report')
        published[row['period']] = row['rows_count']
    return run_id, True, published


if __name__=='__main__' and sys.argv[1:]==['--inspect']:
    print(json.dumps(read_db(*json.load(sys.stdin)),default=str))
