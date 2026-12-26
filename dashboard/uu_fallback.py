"""UU is a separate read-only channel for interrupted source jobs. No submission here."""
import base64
import hashlib
import json
import logging
import os
from pathlib import Path
import re
import sqlite3
import sys
import time
from uuid import uuid4

ROOT=Path(__file__).resolve().parents[1]
OUT=ROOT/'dashboard/runtime/unknown-watch/uu-fallback'
EXE=r'D:\uu远程\GameViewer\bin\uuyc-cli.exe'
HOSTS={
    'rpa_C':('DESKTOP-HILFQI0',{'rpa_C':'rpa_C'}),
    'rpa_D':('DESKTOP-EEOIIBE',{'rpa_D':'rpa_D'}),
    'rpa_G':('DESKTOP-FIAHSIL',{'rpa_G':'rpa_G'}),
    'rpa_H':('DESKTOP-UG3H5KK',{'rpa_H':'rpa_H','rpa_H_DSH':r'rpa_H\deepseek-harness'}),
    'rpa_I':('SC-202603071142',{'rpa-I-project':'rpa-I/project-agent','rpa-I-production':'rpa-I','rpa_I':'rpa_I'}),
    'rpa_J':('DESKTOP-TSPRTDC',{'rpa_J_code':'rpa_J_code'}),
    'rpa_K':('SC-202609211911',{'rpa_K':'rpa_K','rpa_K_code':'rpa_K_code'}),
}


def route(p):
    source=p['req']['source']
    host,peers=HOSTS.get(source,(None,{}))
    receiver=p.get('receiver') or source
    if host and receiver in peers:
        return host,peers[receiver]


def identity(p,proof,now):
    target=route(p)
    return bool(target and isinstance(proof,dict) and
                proof.get('host')==target[0] and proof.get('ref')==p['req']['ref']
                and proof.get('request_id')==p.get('request_id')
                and proof.get('receiver')==p.get('receiver',p['req']['source'])
                and proof.get('session')==p.get('session')
                and type(proof.get('checked')) in (int,float) and 0<=now-proof['checked']<=300)


def can_review(p,proof,now):
    """Receiver restart can authorize ONE observatory read, never a new collection."""
    return bool(identity(p,proof,now) and p.get('fallback_needed') and not p.get('uu_reviewed')
                and p.get('audit_needed') and p.get('request_id')==p.get('startup_error_id')
                and p.get('startup_error_id') and not any(p.get(k) for k in
                    ('accepted','session','observed_end','execution_watch','audit'))
                and (p.get('result') or {}).get('status')=='uncertain'
                and proof.get('ready') is True and type(proof.get('pid')) is int and proof['pid']>0
                and type(proof.get('boot')) in (int,float) and p.get('result_at',now)<proof['boot']<=now+15)


def matches_session(p,proof,now):
    import task_budget
    watch=p.get('execution_watch') or {}
    answer=proof.get('answer') or {}
    return bool(identity(p,proof,now) and proof.get('idle') is True and proof.get('queued')==0
                and p.get('session') and watch.get('session')==p['session']
                and watch.get('ref')==p['req']['ref'] and type(watch.get('turn')) is int
                and proof.get('turn')==watch['turn'] and isinstance(answer,dict)
                and answer.get('ref')==p['req']['ref'] and not task_budget.in_flight(answer))


def latest(packet):
    ref=packet['req']['ref']
    if not re.fullmatch('[0-9a-f]{32}',ref):
        return {}
    try:
        value=json.loads((OUT/(ref+'.json')).read_text(encoding='utf8'))
        return value if isinstance(value,dict) else {}
    except (OSError,ValueError):
        return {}


PROBE=r"""
$ErrorActionPreference='Stop'
$a=[Text.Encoding]::UTF8.GetString([Convert]::FromBase64String('PAYLOAD'))|ConvertFrom-Json
if($env:COMPUTERNAME -cne $a.host){throw 'wrong host'}
$file=Join-Path $HOME ('.agent-peer-bridge\'+$a.folder+'\executor.json')
$cfg=Get-Content -Raw -Encoding UTF8 -LiteralPath $file|ConvertFrom-Json
$all=[IO.File]::ReadAllText((Join-Path $cfg.state_dir 'sessions.json'))|ConvertFrom-Json
$rx=@(Get-CimInstance Win32_Process|Where-Object {$_.Name -match '^pythonw?\.exe$' -and $_.CommandLine -like '*apb.executor*' -and $_.CommandLine.Contains($file)})
$r=@{host=$env:COMPUTERNAME;ready=$false;ref=$a.ref;request_id=$a.request_id;session=$a.session;receiver=$a.receiver}
$r.receivers=@($rx|ForEach-Object {
 @{pid=$_.ProcessId;parent=$_.ParentProcessId;boot=([DateTimeOffset]$_.CreationDate).ToUnixTimeSeconds()}
})
$r.paths_ready=[bool]($cfg.backend_options.binary -and (Test-Path -LiteralPath $cfg.backend_options.binary -PathType Leaf) -and $cfg.workspaces.rpa -and (Test-Path -LiteralPath $cfg.workspaces.rpa -PathType Container))
if($a.session){
 $s=$all.psobject.properties[$a.session].Value
 if($s){
  $r.queued=$s.queue.Count
  $r.turn=$s.turns
  $r.idle=[bool](!$s.pid -and !$s.launching -and $s.queue.Count -eq 0 -and $s.status -in @('idle','completed','stopped'))
  if($r.idle -and !$s.last_result.is_error -and $s.last_result.result.Length -lt 12000){
   try{$ans=$s.last_result.result|ConvertFrom-Json
       if($ans.ref -ceq $a.ref){$r.answer=$ans}}catch{}
  }
 }
}
$r|ConvertTo-Json -Compress -Depth 14
"""


def receiver_status(info):
    """A Windows venv launcher and its direct child share one config. Use the earlier boot."""
    rows=info.pop('receivers',None)
    paths=info.pop('paths_ready',False)
    info['ready']=False
    if not isinstance(rows,list) or len(rows) not in (1,2) or paths is not True:
        return
    if not all(isinstance(r,dict) and all(type(r.get(k)) is int and r[k]>0
               for k in ('pid','parent','boot')) for r in rows):
        return
    ids={r['pid'] for r in rows}
    roots=[r for r in rows if r['parent'] not in ids]
    if len(ids)!=len(rows) or len(roots)!=1:
        return
    root=roots[0]
    if all(r is root or (r['parent']==root['pid'] and r['boot']>=root['boot']) for r in rows):
        info.update(ready=True,pid=root['pid'],boot=root['boot'])


def read_one(device,p,terminal):
    host,folder=route(p)
    query=dict(host=host,folder=folder,ref=p['req']['ref'],request_id=p.get('request_id'),
               session=p.get('session'),receiver=p.get('receiver',p['req']['source']))
    code=PROBE.replace('PAYLOAD',base64.b64encode(json.dumps(query).encode()).decode())
    info=terminal(EXE,device,code,timeout=40,session_prefix='bfRead',paced_frames=True)
    info['checked']=time.time()
    if not identity(p,info,time.time()):
        raise ValueError('wrong UU receipt')
    receiver_status(info)
    return info


def deferred(host,now):
    try:
        return float((OUT/(host+'.retry')).read_text(encoding='ascii'))>now
    except (ValueError,OSError):
        return False


def record_failure(host,now):
    dest=OUT/(host+'.retry')
    dest.write_text(str(now+300),encoding='ascii')


def clear_failure(host):
    (OUT/(host+'.retry')).unlink(missing_ok=True)


def candidates(db,now):
    due=[]
    for ref,created,machine,body in db.execute('SELECT id,created,machine,receipt FROM dispatch'):
        p=json.loads(body)
        req=p['req']
        if (req.get('ref')!=ref or not re.fullmatch('[0-9a-f]{32}',ref) or req.get('pilot')
                or not route(p) or p.get('j_uu') or not p.get('submission_started')):
            continue
        if deferred(route(p)[0],now):
            continue
        if not (p.get('fallback_needed') or p.get('startup_error_id') or
                (now-created>=600 and (p.get('audit_needed') or machine.startswith('tracking:')
                                        or not p.get('execution_watch')))):
            continue
        prev=latest(p)
        changed=prev.get('session')!=p.get('session') or prev.get('request_id')!=p.get('request_id')
        last=0 if changed else prev.get('checked',0)
        if now-last>=(600 if prev.get('idle') else 180):
            due.append((last,created,ref,p))
    return [x[-1] for x in sorted(due)]


# Pin renamed UU devices to the ID verified against COMPUTERNAME.
# The remote probe still checks COMPUTERNAME before reading any session.
DEVICE_DIGESTS={
    'rpa_C':'c5a134b99fc8712703aad877703baa83c58969450b6fdc8fb0d8259c40039071',
    'rpa_D':'132aba46ebc85038fb4fdf8e790c65bac898a8c7527999a7edabd10b326e1348',
    'rpa_G':'d4efb1def84d855b9d9f40903ad5d085546aa851022968c9933369b5d1a28bc3',
    'rpa_H':'90e0aacdc2717a4bf534733aef2ed20302ea41ce94d52c01649dd8fea6ea2890',
    'rpa_I':'3934e31ecf177e46a419aeba58a7ab11be0f038e0e2ac638b927ca8287ca5484',
    'rpa_J':'deb24f8db8067103d6a6ec0a96ae94bd3d209dc314613dce683fca821a5ac2a7',
    'rpa_K':'a89e87abf1e83b3640288f77fb40a97d8ecf1dccb271af970cfdb65c27be7eb9',
}


def unique_device(host,devices,*,require_online=True):
    """UU lists rpa_X. The Windows hostname is only for checking the remote end."""
    source=next((s for s,(name,_) in HOSTS.items() if name==host),None)
    if not source:
        return None
    matches=[v for v in devices if str(v.get('deviceName','')).casefold()==source.casefold()]
    if len(matches)!=1 or matches[0].get('deviceName')!=source:
        return None
    device=matches[0]
    if require_online and device.get('isOnline') is not True:
        return None
    uid=device.get('deviceId')
    if not isinstance(uid,str) or not uid or sum(v.get('deviceId')==uid for v in devices)!=1:
        return None
    if hashlib.sha256(uid.encode()).hexdigest()!=DEVICE_DIGESTS.get(source):
        return None
    return device


def poll_device(host,packets,devices,terminal):
    device=unique_device(host,devices)
    if not device:
        record_failure(host,time.time())
        logging.warning('UU device not uniquely online %s',host)
        return
    from tools.agent_quota_watch import run_command
    r=run_command([EXE,'term','-d',str(device['deviceId']),'ls','--json'],timeout=22)
    if r.returncode or json.loads(r.stdout).get('success') is not True:
        raise RuntimeError('terminal offline')
    for p in packets[:3]:
        info=read_one(device,p,terminal)
        ref=p['req']['ref']
        path=OUT/(ref+'.json')
        tmp=path.with_suffix('.'+uuid4().hex+'.tmp')
        tmp.write_text(json.dumps(info,ensure_ascii=False),encoding='utf8')
        os.replace(tmp,path)
        clear_failure(host)
        logging.info('UU checked %s %s receiver_ready=%s idle=%s',host,ref,info.get('ready'),info.get('idle'))


def run():
    from concurrent.futures import ThreadPoolExecutor
    from contextlib import closing
    import site
    site.addsitedir(str(ROOT/'.venv/Lib/site-packages'))
    sys.path.insert(0,str(ROOT))
    from tools.agent_quota_watch import CLOSE_QUEUE,device_inventory,retry_terminal_closes,terminal_json
    OUT.mkdir(parents=True,exist_ok=True)
    logging.basicConfig(filename=OUT/'worker.log',level=logging.INFO,encoding='utf8',
                        format='%(asctime)s %(levelname)s %(message)s')
    with closing(sqlite3.connect((OUT.parent/'state.sqlite3').as_uri()+'?mode=ro',uri=True)) as db:
        groups={}
        for p in candidates(db,time.time()):
            groups.setdefault(route(p)[0],[]).append(p)
    pending_close = any(CLOSE_QUEUE.glob('*.json'))
    if not groups and not pending_close:
        return
    devices=device_inventory(EXE)
    with ThreadPoolExecutor(max_workers=2) as pool:
        checks={host:pool.submit(poll_device,host,ps,devices,terminal_json) for host,ps in groups.items()}
        if pending_close:
            cleanup = pool.submit(retry_terminal_closes, EXE, devices)
        for host,future in checks.items():
            try:
                future.result()
            except Exception as exc:
                record_failure(host,time.time())
                logging.warning('UU check %s deferred %s',host,type(exc).__name__)
        if pending_close:
            cleanup.result()


if __name__=='__main__':
    run()
