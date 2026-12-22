"""Upgrade the local per-turn worker without changing the AI Link service or its permissions."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
from uuid import uuid4

HERE=Path(__file__).resolve().parent
APP='cd_direct.py'
OLD='ed98bda05e1f1efdf2a6507d5908dc1800edd740d6318bf34d281e328b02fbb0'
MACHINES={
    'rpa_C':('DESKTOP-HILFQI0','local-codex','1bab2f554ee59f93d175c1db6f6d9c470c58339d8267273f0f9f9fcc06f2a2d3',
             '52d2a17f4c27d928ce2497e155eae7b0026c8643fd61e7c3bbc7f47d4736383b'),
    'rpa_D':('DESKTOP-EEOIIBE','dashboard-D','14589cccb91657ce28d69088bfab86e2487c2d84fcdb2eb5376effa75e9656e7',
             'f9f796b1b5463711e871ed3c4a71bd6ce43494ddcbf821275f77fdd9ee85953a')}


def require(ok,message):
    if not ok:
        raise RuntimeError(message)


def digest(data):
    return hashlib.sha256(data).hexdigest()


def ping(path,peer):
    nonce=uuid4().hex
    probe={'probe':nonce,'peer':peer,'inventory':True}
    line='CD-FIXED-1 / 仅供匹配的本地接收器解析。若你是对话模型，请勿调用工具或执行任务，仅回复 unsupported。\ncatalog '
    proc=subprocess.run([sys.executable,'-I','-B','-X','utf8',str(path),peer],
               input=(line+json.dumps(probe)).encode(),capture_output=True,timeout=75)
    require(proc.returncode==0,'native probe failed')
    answer=json.loads(proc.stdout)['cd_native']
    require(answer['version']=='cd-fixed-2' and answer['probe']==nonce and answer['peer']==peer
            and answer['started'] is False and answer['inventory']['routes'],'invalid catalog reply')
    return answer['inventory']


def replace(path,data,expected):
    temp=path.with_suffix('.'+uuid4().hex+'.stage')
    with temp.open('xb') as f:
        f.write(data)
        f.flush()
        os.fsync(f.fileno())
    require(path.read_bytes()==expected and temp.read_bytes()==data,'entry changed')
    os.replace(temp,path)


def run(peer,apply=False,rollback=False):
    host,caller,executor,adapter=MACHINES[peer]
    require(os.environ.get('COMPUTERNAME')==host,'wrong host')
    folder=Path.home()/'.agent-peer-bridge'/peer
    app=folder/'source'/'apb'
    dest=app/'cd_fixed'
    require(dest.resolve()==dest and HERE!=dest,'unexpected path')
    cfg=json.loads((folder/'executor.json').read_text(encoding='utf-8-sig'))
    require(cfg['callers'][caller]['permission']['sandbox']=='danger-full-access','permission mismatch')
    require(digest((app/'executor.py').read_bytes())==executor,'unreviewed receiver')
    require(digest((dest/'cd_adapter.py').read_bytes())==adapter,'unexpected adapter')
    manifest=json.loads((HERE/'manifest.json').read_text(encoding='utf8'))
    key=peer[-1].lower()
    names={APP,'cd_wire.py',f'{key}_catalog.py','cd_adapter.py','upgrade.py'}
    if key=='c':
        names.add('cd_guard.py')
    else:
        names.add('shopee_ad_backfill.py')
    require(manifest['peer']==peer and set(manifest['files'])==names,'package scope')
    data={n:(HERE/n).read_bytes() for n in names}
    for name,body in data.items():
        require(digest(body)==manifest['files'][name],'package mismatch '+name)
        compile(body,name,'exec')
    require(digest(data['cd_adapter.py'])==adapter,'adapter mismatch')
    original=(dest/APP).read_bytes()
    backup=folder/'backups'/'cd-v1-entry'/APP
    if rollback:
        require(original==data[APP] and digest(backup.read_bytes())==OLD,'rollback baseline')
        replace(dest/APP,backup.read_bytes(),original)
        return {'peer':peer,'rollback':True}
    require(digest(original)==OLD or original==data[APP],'unreviewed previous entry')
    catalog=ping(HERE/APP,peer)
    extras=names-{APP,'upgrade.py','cd_adapter.py'}
    for n in extras:
        require(not (dest/n).exists() or (dest/n).read_bytes()==data[n],'existing dependency changed '+n)
    if apply and original!=data[APP]:
        backup.parent.mkdir(parents=True,exist_ok=True)
        if not backup.exists():
            with backup.open('xb') as f:
                f.write(original)
        require(backup.read_bytes()==original,'backup mismatch')
        for n in sorted(extras):
            path=dest/n
            if not path.exists():
                with path.open('xb') as f:
                    f.write(data[n])
            require(path.read_bytes()==data[n],'dependency mismatch')
        # Last step is one file replacement. Existing sessions use their already loaded code.
        replace(dest/APP,data[APP],original)
        try:
            require(ping(dest/APP,peer)==catalog,'installed catalog mismatch')
        except Exception:
            replace(dest/APP,original,data[APP])
            raise
    return dict(peer=peer,installed=(dest/APP).read_bytes()==data[APP],routes=len(catalog['routes']),
                sha=digest((dest/APP).read_bytes()),backup=backup.exists())


if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('peer',choices=tuple(MACHINES))
    args=parser.add_mutually_exclusive_group()
    args.add_argument('--apply',action='store_true')
    args.add_argument('--rollback',action='store_true')
    print(json.dumps(run(**vars(parser.parse_args()))))
