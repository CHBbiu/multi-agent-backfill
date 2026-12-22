"""One harmless native round trip via the same AI Link as the dispatcher. Never sends a collection."""
import argparse
import json
import os
from pathlib import Path
import re
import sys
import time
from uuid import uuid4

ROOT=Path(__file__).resolve().parents[2]
sys.path.insert(0,str(ROOT/'dashboard'))
import cd_direct as cd
from agent_check import linked,require_online_peer

runtime=ROOT/'dashboard/runtime/unknown-watch'
flag=runtime/'cd-direct.json'

def configure(peer,enable,version=cd.VERSION):
    flags=json.loads(flag.read_text(encoding='utf8')) if flag.exists() else {}
    if enable:
        flags[peer]=version
    else:
        flags.pop(peer,None)
    tmp=flag.with_suffix('.'+uuid4().hex+'.tmp')
    tmp.write_text(json.dumps(flags),encoding='utf8')
    os.replace(tmp,flag)
    print('routes',json.loads(flag.read_text(encoding='utf8')))

def run(source,nonce,activate=False,catalog=False,samples=None):
    if not re.fullmatch('[0-9a-f]{32}',nonce):
        raise ValueError('probe id')
    path=runtime/('cd-probe-'+source+'-'+nonce+'.json')
    record=json.loads(path.read_text(encoding='utf8')) if path.exists() else dict(client_id=nonce,peer=source,start=time.time())
    version=cd.CATALOG_VERSION if catalog else cd.VERSION
    if record.get('mode',version)!=version or record.get('samples',samples)!=samples:
        raise ValueError('use the original probe inputs')
    record.update(mode=version,samples=samples)
    message=cd.PREFIX+'ping '+nonce
    if catalog:
        message=cd.PREFIX+'catalog '+json.dumps(dict(probe=nonce,peer=source,inventory=True,
                            samples=samples or []),ensure_ascii=False,separators=(',',':'))
    if len(message)>15900:
        raise ValueError('split the sample')
    def save():
        tmp=path.with_suffix('.tmp')
        tmp.write_text(json.dumps(record),encoding='utf8')
        os.replace(tmp,path)
    save()
    print('probe',source,nonce,flush=True)
    with linked(source) as (peer,client):
        if peer!=source:
            raise ValueError('receiver changed')
        require_online_peer(peer,client)
        if not record.get('session_id'):
            if record.get('request_id'):
                out=client.tool('request_status',request_id=record['request_id'])
            else:
                out=client.tool('start_session',peer=peer,workspace='rpa',client_id=nonce,
                         title='固定入口只读连通测试',text=message,effort='medium')
            r=out.get('result') or {}
            record.update(request_id=out.get('id'),session_id=r.get('session_id'),accepted=time.time())
            save()
        sid=record['session_id']
        if not sid or not record['request_id']:
            raise SystemExit('unconfirmed, retry with the same probe id')
        for _ in range(12):
            out=client.tool('read_session',peer=peer,session_id=sid,limit=1)
            value=out.get('result') or {}
            if value.get('status') not in ('idle','completed'):
                time.sleep(1)
                continue
            if (value.get('session_id')!=sid or value.get('turns')!=1 or value.get('queued')!=0
                or (value.get('last_result') or {}).get('is_error')):
                raise SystemExit('unexpected response')
            try:
                reply=json.loads(value['last_result']['result'])
            except (TypeError,KeyError,ValueError):
                raise SystemExit('No native reply. Leave routing unchanged.') from None
            if (reply.get('version')!=version or reply.get('peer')!=peer
                or reply.get('probe')!=nonce or reply.get('started') is not False
                or not record['start']-10<=reply['at']<=time.time()+10):
                raise SystemExit('native receipt not confirmed')
            if catalog:
                routes=(reply.get('inventory') or {}).get('routes')
                checks=reply.get('checks',[])
                if (not routes or [i['ledger_id'] for i in checks]!=[s['scope']['ledger_id'] for s in samples or []]):
                    raise SystemExit('catalog scope not confirmed')
                record.update(inventory=reply['inventory'],checks=checks)
            record.update(observed=time.time(),native_at=reply['at'],version=reply['version'])
            save()
            print('verified',peer,version,'elapsed',round(record['observed']-record['start'],2),
                  'routes',len((record.get('inventory') or {}).get('routes',[])),'checks',len(record.get('checks',[])))
            if activate:
                if time.time()-record['start']>300:
                    raise SystemExit('stale probe')
                configure(peer,True,version)
            return record
    raise SystemExit('not finished, reuse this probe id')

if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('peer',choices=['rpa_C','rpa_D'])
    parser.add_argument('--probe')
    parser.add_argument('--catalog',action='store_true')
    parser.add_argument('--samples',type=Path)
    mode=parser.add_mutually_exclusive_group()
    mode.add_argument('--enable',action='store_true')
    mode.add_argument('--disable',action='store_true')
    args=parser.parse_args()
    if args.disable:
        configure(args.peer,False)
    else:
        run(args.peer,args.probe or uuid4().hex,args.enable,args.catalog,
            json.loads(args.samples.read_text(encoding='utf8')) if args.samples else None)
