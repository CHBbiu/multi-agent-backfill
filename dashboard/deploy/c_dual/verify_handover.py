import os,json,sys,tempfile,subprocess
from types import SimpleNamespace
from pathlib import Path
import c_route as r
base=Path.home()/'.agent-peer-bridge'/'rpa_C'
exe=json.loads((base/'executor.json').read_text(encoding='utf-8-sig'))['backend_options']['binary']
argv=[exe,'exec','--json','--ephemeral','--skip-git-repo-check','--sandbox','read-only','-c',r.MODEL,'-']
with tempfile.TemporaryDirectory() as tmp:
    path=Path(tmp)/'case.jsonl'
    path.write_bytes((base/'executor-state'/'turns'/'65e4acd6-97e1-4f28-ba62-005e44500c32.1.jsonl').read_bytes())
    path.with_suffix('.stderr').touch()
    old=SimpleNamespace(pid=-1,poll=lambda:1)
    owner=SimpleNamespace(processes={},save=lambda:None,backend=SimpleNamespace(clean_env=os.environ.copy))
    item=dict(turns=1,logs=[str(path)],pid=-1,stderr_log=str(path.with_suffix('.stderr')),cwd=tmp)
    cmd,env=r.primary('offline',item,argv,{},'Reply only FALLBACK_OK. Use no tools.')
    assert item['c_route']=='openai'
    assert r.KEY not in env and 'model="gpt-6.3-astra"' in cmd
    assert r.retry(owner,'offline',item,1,old)
    proc=owner.processes['offline']
    code=proc.wait(timeout=240)
    records=[json.loads(l) for l in path.read_text(encoding='utf8').splitlines()]
    assert code==0 and records[-1]['type']=='turn.completed'
    assert any('FALLBACK_OK' in q.get('item',{}).get('text','') for q in records)
    print('ok',item['c_route'],item['turns'])
