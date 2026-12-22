"""C owner-operated single-report entry. Requires a separately held dispatch."""
import datetime as dt
import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
import sys

REPORTS={'pdd_product_promotion_daily_data':'promotion',
         'pdd_star_shop_promotion_daily_data':'star_shop_promotion'}


def require_login(shop, account):
    if (not account or shop not in (account.get('shop_name'), account.get('db_shop_name'))
            or not all(str(account.get(k) or '').strip() for k in ('username','password'))):
        raise ValueError('No matching configured merchant login')


def arguments(scope, shops):
    day=dt.date.fromisoformat(scope['business_day'])
    if day.isoformat()!=scope['business_day'] or scope['table'] not in REPORTS:
        raise ValueError('Invalid daily scope')
    match=re.fullmatch(r'(.+) \[([\w-]+)\]',scope['account_name'])
    if not match:
        raise ValueError('No account alias')
    name,alias=match.groups()
    job='pdd_promotion.'+hashlib.sha256((name+'|'+alias).encode()).hexdigest()[:20]
    entries=[s for s in shops if str(s.get('mall_id') or s.get('state_dir_name'))==alias]
    if scope['job_code']!=job or len(entries)!=1 or entries[0]['shop_name']!=name:
        raise ValueError('Ambiguous or changed registered shop')
    return ['--shop-name',name,'--stat-date',day.isoformat(),'--report',REPORTS[scope['table']],
            '--login-timeout','60']


def main(raw,execute):
    packet=json.loads(raw)
    scope=packet['scope']
    ref=packet['ref']
    if (os.environ.get('COMPUTERNAME')!='DESKTOP-HILFQI0'
            or Path.cwd()!=Path(r'D:\repos\Not-JD\newbrand.data.com')
            or not re.fullmatch('[0-9a-f]{32}',ref) or packet['source']!='rpa_C'
            or packet['phase']!='execute' or not 0<packet['deadline']-dt.datetime.now().timestamp()<=5400):
        raise ValueError('Wrong host, request or deadline')
    prod=Path.home()/'Desktop/D-DataCollector/D-DataCollector'
    for kind in ('data','config'):
        if not (prod/kind).is_dir():
            raise FileNotFoundError(kind)
        os.environ['D_COLLECTOR_'+kind.upper()+'_DIR']=str(prod/kind)
    credentials=prod/'_internal/rpa/common/pdd_accounts.json'
    if not credentials.is_file():
        raise FileNotFoundError('Production shop configuration missing')
    os.environ['D_COLLECTOR_PDD_ACCOUNTS']=str(credentials)
    os.environ['PYTHONUTF8']='1'
    sys.path.insert(0,str(Path.cwd()))
    from collector_center.runtime import data_dir,config_dir
    from collector_center.availability_bridge import catalog
    from collector_center.executor import execute_task
    from rpa.common.pdd_accounts import find_pdd_account
    from collector_center.rpa_c_repair_backend import MachineBackend
    from types import SimpleNamespace
    if data_dir().resolve()!=prod/'data' or config_dir().resolve()!=prod/'config':
        raise RuntimeError('Runtime directories mismatch')
    args=arguments(scope,catalog('pdd_promotion'))
    require_login(args[1],find_pdd_account(args[1]))
    if MachineBackend.guard(MachineBackend.__new__(MachineBackend),
                            SimpleNamespace(task='pdd_promotion',backend='collector'),
                            dt.date.fromisoformat(args[3])):
        raise RuntimeError('Production task unavailable')
    db=sqlite3.connect((prod/'data/collector.sqlite').as_uri()+'?mode=ro',uri=True)
    rows=db.execute("select status,arguments from task_runs where task_id=? and started_at>=?",
                    ('pdd_promotion',packet['since']))
    for status,blob in rows:
        prior=json.loads(blob)
        if status=='running' or (args[1] in prior and args[3] in prior and
                                 ('--report' not in prior or args[5] in prior)):
            raise RuntimeError('Check existing job')
    db.close()
    path=Path(__file__).with_name('pdd_'+ref+'.json')
    if path.exists():
        raise RuntimeError('Original claim exists')
    print('CHECK_OK',scope['ledger_id'],args[5],flush=True)
    if not execute:
        return
    with path.open('x',encoding='utf8') as f:
        json.dump(dict(ref=ref,scope=scope,claimed=dt.datetime.now().isoformat()),f)
    result=execute_task('pdd_promotion',args)
    report={k:result.get(k) for k in ['run_id','status','exit_code','log_path']}
    report.update(ref=ref,scope=scope)
    path.with_suffix('.done').write_text(json.dumps(report),encoding='utf8')
    print('FINISHED',ref,report['run_id'],report['status'],flush=True)


if __name__=='__main__':
    import base64
    main(base64.b64decode(sys.argv[1]),sys.argv[2:]==['--execute'])
