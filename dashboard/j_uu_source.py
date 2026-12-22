"""Fixed J operations. Installed by digest on J, never accepts a command, path or model."""
import base64
import datetime as dt
import json
import os
from pathlib import Path
import re
import sqlite3
import subprocess
import sys
import time

HOST = 'DESKTOP-TSPRTDC'
HOME = Path.home()
PROJECT = HOME / 'Desktop/jd-mogujie-rpa-20261110-173225'
BRIDGE = HOME / '.agent-peer-bridge'
STATE = BRIDGE / 'rpa_J_code/executor-state'
RUNS = BRIDGE / 'rpa_J_code/uu-runs'
DB = 'd_root_project_mid_db_financialanalysis'
TASK = 'd_root_project_task_db'
BJ = dt.timezone(dt.timedelta(hours=8))
JD = 'jd_shangzhi_supply_chain_product_daily'
MG = 'mogujie_account_detail'
# job code, account, ledger label, physical shop, column, date, browser, CLI
ROUTES = {
    JD: ('jd-shangzhi-supply-chain', 76, '魔渍旗舰店004', '魔渍旗舰店004',
         'rpa_shop_name', 'stat_date', 22360, ('run-one','--account-id','76','--close-browser')),
    MG: ('mogujie-account-detail', 82, '蘑菇街商家后台', '慕可洗护店专营店',
         'shop_name', 'booked_at', 22361, ('run','--scheduled','--close-browser')),
}


def matches(scope):
    route = ROUTES.get(scope.get('table'))
    return bool(route and (scope.get('job_code'), scope.get('account_id'), scope.get('account_name')) == route[:3]
                and type(scope.get('ledger_id')) is int and scope['ledger_id'] > 0
                and re.fullmatch(r'\d{4}-\d\d-\d\d', str(scope.get('business_day'))))


def expected_plan(scope):
    code, _, _, shop, col, date, _, args = ROUTES[scope['table']]
    return dict(database=DB, table=scope['table'], account_column=col, account_value=shop, date_column=date,
                entry='main.py '+code+' '+' '.join(args), locking='AUTO_HELD + J UU + 原浏览器档案锁',
                recovery_source='j_uu')


def relay(ref):
    with sqlite3.connect((BRIDGE/'rpa_J/relay.db').as_uri()+'?mode=ro', uri=True, timeout=3) as db:
        db.row_factory = sqlite3.Row
        rows = db.execute("SELECT id,status,result_json,is_error FROM requests WHERE caller='local-codex' "
                          "AND peer='rpa_J_code' AND client_id=? AND operation IN ('start_session','send_message')",
                          (ref,)).fetchall()
    if not rows:
        return 'absent', None, None
    if len(rows) != 1:
        return 'unknown', None, None
    row = rows[0]
    info = json.loads(row['result_json'] or '{}')
    if (row['status']=='failed' and row['is_error'] and
            info == {'outcome':'executor_error','reason':'FileNotFoundError'}):
        return 'not_launched', None, row['id']
    sid = info.get('session_id') if isinstance(info,dict) else None
    if row['status']!='completed' or not sid:
        return 'unknown', None, row['id']
    return 'submitted', sid, row['id']


def session_info(packet, sessions):
    status, sid, request_id = relay(packet['ref'])
    expected = packet.get('session')
    if expected and expected != sid:
        return dict(link='unknown')
    if not sid:
        return dict(link=status,request_id=request_id)
    case = sessions.get(sid, {})
    if not re.fullmatch('[a-f0-9-]{36}',sid) or case.get('turns') != 1 or case.get('queue') != []:
        return dict(link='unknown')
    running = case.get('status') not in ('idle','stopped','completed') or bool(case.get('pid'))
    res = dict(link='running' if running else 'ended', session=sid,request_id=request_id)
    path = STATE/'turns'/(sid+'.1.jsonl')
    if path.is_file():
        # Only expose booleans, never forward tool output or log text.
        lines = path.read_text(encoding='utf8',errors='replace').splitlines()
        res['model_timeout'] = any('超过最大时长' in s or 'stream disconnected' in s for s in lines[-8:])
        for line in lines:
            event=json.loads(line)
            item=event.get('item') or {}
            if (event.get('type')=='item.completed' and item.get('type')=='command_execution'
                    and item.get('exit_code')==0 and 'main.py' in str(item.get('command'))
                    and packet['job_code'] in str(item.get('command'))):
                output=item.get('aggregated_output') or ''
                if ('stage=availability' in output and packet['table'] in output
                        and packet['business_day'] in output and 'source=rpa_J' in output):
                    res['business_trace']=True
    final = case.get('last_result') or {}
    if not running and final.get('exit_code') == 0 and not final.get('is_error'):
        try:
            ans = json.loads(final.get('result',''))
            if ans.get('ref') == packet['ref'] and ans.get('status') in ('completed','failed','ready','wait','blocked'):
                res['original'] = {k:ans[k] for k in ('status','ref','run_id','terminal','started','reason_code',
                    'confirmed_not_started','full_scope_verified','until') if k in ans}
        except (ValueError,AttributeError,TypeError):
            pass
    return res


def query(cur, sql, params=()):
    cur.execute('SELECT '+sql, params)
    return cur.fetchall()


def inspect_db(cur, p):
    table = p['table']
    code, aid, label, shop, col, date, port, args = ROUTES[table]
    day = p['business_day']
    ledger = query(cur, f"id,state,rows_count,reported_at,reason FROM {TASK}.data_availability_status "
                   "WHERE id=%s AND source_type='rpa_J' AND job_code=%s AND table_name=%s AND period_type='day' "
                   "AND period=%s AND account_id=%s AND account_name=%s",(p['ledger_id'],code,table,day,aid,label))
    if len(ledger)!=1:
        return dict(block='scope')
    row = ledger[0]
    actual = query(cur,f"COUNT(*) n FROM {DB}.{table} WHERE {col}=%s AND {date}>=%s "
                       f"AND {date}<DATE_ADD(%s, INTERVAL 1 DAY)", (shop,day,day))[0]['n']
    status = row['state']
    info = dict(ledger=status,reported=str(row['reported_at']),count=actual,
                verified=(status=='READY' and actual>0 and actual==row['rows_count']) or
                         (status=='EMPTY' and actual==0 and row['rows_count'] in (0,None)))
    if status != 'UNKNOWN' or str(row['reported_at'])!=p.get('baseline'):
        return dict(info,block='changed')
    if actual:
        return dict(info,block='existing_rows')
    now = dt.datetime.now(BJ)
    if (str(row['reported_at'])[:10]!=now.date().isoformat() or
            day!=(now.date()-dt.timedelta(days=1)).isoformat() or now.hour==23 and now.minute>=45):
        return dict(info,block='date')
    if invalid_login(str(row.get('reason') or '')):
        return dict(info,block='invalid_credentials')
    active = query(cur, f"id,source_type,job_code,table_name,period,account_id,state FROM {TASK}.availability_backfill_job "
                   "WHERE active=1 AND (source_type='rpa_J' OR table_name=%s)",(table,))
    if (len(active)!=1 or active[0]['id']!=p['ref'] or active[0]['state']!='AUTO_HELD' or
            active[0]['source_type']!='rpa_J' or active[0]['job_code']!=code or active[0]['table_name']!=table or
            str(active[0]['period'])[:10]!=day or active[0]['account_id']!=aid):
        return dict(info,block='guard')
    bound=query(cur, f"a.account_id,a.account_name,a.browser_port FROM {TASK}.rpa_task_account_binding b "
                f"JOIN {TASK}.rpa_platform_account a ON a.account_id=b.account_id "
                "WHERE b.task_code=%s AND b.enabled=1 AND a.enabled=1",(code,))
    if len(bound)!=1 or (bound[0]['account_id'],bound[0]['account_name'],bound[0]['browser_port'])!=(aid,label,port):
        return dict(info,block='binding')
    return info


def invalid_login(text):
    return bool(re.search(r'invalid_credentials|incorrect.password|wrong_password|invalid_password|account_password_mismatch|'
                          r'(?:账号|账户|密码|用户名)(?:或密码|和密码|与密码|/密码)?(?:输入)?(?:错误|不匹配|不正确|有误)',text,re.I))


def quiet(sessions):
    with sqlite3.connect((BRIDGE/'rpa_J/relay.db').as_uri()+'?mode=ro',uri=True,timeout=3) as db:
        if db.execute("SELECT 1 FROM requests WHERE peer='rpa_J_code' AND operation IN "
                      "('start_session','send_message') AND status NOT IN ('completed','failed','cancelled','expired') LIMIT 1").fetchone():
            return False
    if any(s.get('queue') or s.get('pid') or s.get('status') in ('running','queued','launching')
           for s in sessions.values()):
        return False
    # Original scheduled jobs and collectors always take precedence.
    script = r"""
$ErrorActionPreference='Stop'
$all=Get-ScheduledTask | Where-Object TaskName -Match '^RPA-(JD-Shangzhi|Mogujie)'
if(!$all){exit 2}
foreach($task in $all) {
  if($task.State -eq 'Running'){exit 3}
  $next=($task | Get-ScheduledTaskInfo).NextRunTime
  if($next -and $next -gt (Get-Date) -and $next -lt (Get-Date).AddMinutes(30)){exit 4}
}
if(Get-CimInstance Win32_Process -Filter "Name='python.exe' OR Name='pythonw.exe'" |
   Where-Object { $_.CommandLine -match 'main\.py.*(?:shangzhi|mogujie)|run_jd_shangzhi|run_mogujie' }){exit 5}
"""
    return subprocess.run(['powershell.exe','-NoProfile','-NonInteractive','-Command',script],
                          capture_output=True,timeout=22).returncode==0


def profile_idle(table):
    # Probe only an existing lock; the production browser acquires it again itself.
    from src.rpa_core.profile_lock import LOCK_FILE_NAME, shared_profile_lock
    profile=PROJECT/'.rpa-profiles'/ROUTES[table][0]/('edge-user-data-account-76' if table==JD else 'edge-user-data')
    if not (profile/LOCK_FILE_NAME).exists():
        return True
    try:
        with shared_profile_lock(profile):
            return True
    except (RuntimeError,OSError):
        return False


def logs(p, offset=0):
    code=ROUTES[p['table']][0]
    path=PROJECT/'logs'/code/(code.replace('-','_')+'.log')
    if not path.exists():
        return 0, ''
    with path.open('rb') as stream:
        size=stream.seek(0,2)
        stream.seek(max(offset,size-65536))
        return size,stream.read().decode('utf8','replace')


def observed(p, text, info):
    return any('stage=availability' in line and 'status=reported' in line and
               'source=rpa_J' in line and 'table='+p['table']+' ' in line and
               'period='+p['business_day']+' ' in line and 'state='+str(info.get('ledger'))+' ' in line
               for line in text.splitlines())


def run_once(p, cur, folder):
    # One persistent claim before the only business launch, including across lost UU replies.
    code, aid, _, _, _, _, _, args = ROUTES[p['table']]
    offset,_=logs(p)
    folder.mkdir(exist_ok=False)
    def record(data,name='result.json'):
        tmp=folder/'pending.json'
        tmp.write_text(json.dumps(data),encoding='ascii')
        os.replace(tmp,folder/name)
        return data
    info=inspect_db(cur,p)
    if (info.get('block') or relay(p['ref'])[0] not in ('absent','not_launched')
            or time.time()>=p['valid_until']):
        return record(dict(action='skipped',block=info.get('block','conflict')))
    try:
        proc=subprocess.Popen([sys.executable,'-X','utf8','-u',str(PROJECT/'main.py'),code,*args],
                              cwd=PROJECT,stdin=subprocess.DEVNULL,stdout=subprocess.PIPE,
                              stderr=subprocess.STDOUT,env=dict(os.environ,PYTHONUTF8='1',PYTHONIOENCODING='utf8'))
    except OSError:
        return record(dict(action='skipped',block='start_failed'))
    # The claim alone is NOT a launch. Publish only after Popen succeeded, before
    # waiting for output. A lost UU reply is reconciled through this same folder.
    started=time.time()
    record(dict(action='claimed',started_at=started),'started.json')
    out=proc.communicate()[0].decode('utf8','replace')
    _,tail=logs(p,offset)
    info=inspect_db(cur,p)
    reported=observed(p,tail,info) and info.get('reported','')>p['baseline']
    ok=proc.returncode==0 and info.get('verified') and reported
    reason='invalid_credentials' if invalid_login(out+'\n'+tail) else (
        'generation_timeout' if 'generation_timeout' in out+tail else 'collect_failed')
    return record(dict(action='finished',started_at=started,ok=bool(ok),reason_code='' if ok else reason,
                       exit_code=proc.returncode,source_report=reported,**info))


def handle(p):
    if (os.environ.get('COMPUTERNAME')!=HOST or not re.fullmatch('[a-f0-9]{32}',p['ref'])
            or not matches(p) or p['action'] not in ('probe','execute','follow')):
        raise ValueError('scope')
    folder=RUNS/p['ref']
    if folder.exists():
        for name in ('result.json','started.json'):
            path=folder/name
            if path.is_file():
                return json.loads(path.read_text('ascii'))
        return dict(action='claimed')
    if p['action']=='follow':
        return dict(action='missing',expired=time.time()>p['valid_until']+30)
    os.chdir(PROJECT)
    sys.path.insert(0,str(PROJECT))
    from src.platforms.jd_shangzhi_supply_chain.repository import connect_database
    sessions=json.loads((STATE/'sessions.json').read_text('utf-8-sig'))
    link=session_info(p,sessions)
    con=connect_database()
    try:
        con.autocommit(True)
        with con.cursor() as cur:
            info=inspect_db(cur,p)
            _,tail=logs(p)
            report=observed(p,tail,info)
            if (info.get('block') or link['link'] not in ('absent','not_launched','ended')
                    or not quiet(sessions) or not profile_idle(p['table'])):
                return dict(action='probe',source_report=report,**info,**link,**({} if 'block' in info else {'block':'busy'}))
            code=ROUTES[p['table']][0]
            repo=(PROJECT/'src/platforms'/code.replace('-','_')/'repository.py').read_text('utf8')
            if 'ON DUPLICATE KEY UPDATE' not in repo.upper() or re.search(r'\bDELETE\s+FROM\b',repo,re.I):
                return dict(action='probe',block='write_mode',**link)
            if p['table']==MG:
                from src.platforms.mogujie_account_detail.config import load_settings
                if load_settings().expected_shop_name!=ROUTES[MG][3]:
                    return dict(action='probe',block='binding',**link)
            if p['action']!='execute':
                return dict(action='probe',**info,**link)
            if not (p.get('never_sent') or link['link']=='not_launched') or time.time()>=p['valid_until']:
                return dict(action='probe',block='expired',**link)
            RUNS.mkdir(parents=True,exist_ok=True)
            return run_once(p,cur,folder)
    finally:
        con.close()


if __name__=='__main__':
    try:
        packet=json.loads(base64.b64decode(sys.argv[1],validate=True))
        result=handle(packet)
        print(json.dumps(dict(result,ref=packet['ref'],host=HOST),separators=(',',':')))
    except Exception as exc:
        print(json.dumps(dict(error=type(exc).__name__)))
