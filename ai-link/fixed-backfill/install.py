"""Deploy only an inspected release to one designated receiver. Does not restart services."""
from pathlib import Path
import os,hashlib,sys,json,tempfile,subprocess
HERE=Path(__file__).resolve().parent
TARGETS={
    'rpa_C':('DESKTOP-HILFQI0','local-codex','379A606E9B42F5A1E458BE0BDF3F3170D5CC49CC321EE626B06FB5A073204DAD'),
    'rpa_D':('DESKTOP-EEOIIBE','dashboard-D','7C9C2D50D5D3DE1D5AEDD9FC70594A63EE358244E64CD24943C9EFF535308DDB')}
def digest(b):
    return hashlib.sha256(b).hexdigest().upper()
def replace(text,before,after):
    if text.count(before)!=1:
        raise ValueError('unfamiliar receiver source: '+before)
    return text.replace(before,after)
def patch(text,peer):
    host,caller,_=TARGETS[peer]
    prompt='        text = self.backend.prompt(text, rules)'
    hook='''        native = text.startswith("CD-FIXED-1 / ")
        if native:
            if (not first or item.get("fork_native") or who.name!=CALLER or item["workspace"]!="rpa"
                    or who.permission.get("sandbox")!="danger-full-access"
                    or os.environ.get("COMPUTERNAME")!=HOST or self.backend.name!="codex"
                    or item["cwd"]!=self.workspaces["rpa"] or item.get("model")):
                item.update(queue=[],status="blocked",updated_at=time.time(),
                            last_result=dict(is_error=True,exit_code=None,result="fixed entry not authorized"))
                self.save()
                return
            item["cd_fixed"]=True
            argv=[sys.executable,"-I","-B","-X","utf8",str(Path(__file__).resolve().parent/"cd_fixed"/"cd_direct.py"),PEER]
            extra_env={}
        else:
            text = self.backend.prompt(text, rules)'''.replace('CALLER',repr(caller)).replace('HOST',repr(host)).replace('PEER',repr(peer))
    text=replace(text,prompt,hook)
    if peer=='rpa_C':
        cmd='            argv, extra_env = c_route.primary(sid, item, argv, extra_env, text)'
        text=replace(text,cmd,'            if not native:\n    '+cmd)
    key='    def turn_result(self, item, exit_code):'
    text=replace(text,key,key+'''
        if item.get("cd_fixed"):
            answers=[x["cd_native"] for x in self.records(item["logs"][-1:]) if "cd_native" in x]
            if len(answers)==1 and exit_code in (None,0):
                return dict(is_error=False,exit_code=exit_code,result=json.dumps(answers[0],ensure_ascii=False,separators=(",",":")))
            return dict(is_error=True,exit_code=exit_code,result="fixed entry receipt pending")''')
    # A native child can hold a business lock. Stop only our own wrapper by process handle.
    text=replace(text,'            interrupt(item["pid"])','''            if item.get("cd_fixed"):
                process=self.processes.get(session_id)
                if not process or process.pid!=item["pid"]:
                    raise Rejected("check original fixed entry process")
                if process.poll() is None:
                    process.terminate()
            else:
                interrupt(item["pid"])''')
    start=text.index('    def op_send_message(')
    end=text.index('    def op_stop_session(',start)
    part=text[start:end]
    before='        item = self.session(who, session_id)'
    part=replace(part,before,before+'''
        if item and (item.get("cd_fixed") or text.startswith("CD-FIXED-1 / ")
                     or any(q.startswith("CD-FIXED-1 / ") for q in item.get("queue",()))):
            raise Rejected("fixed tasks only accept original receipt queries")''')
    text=text[:start]+part+text[end:]
    compile(text,'executor.py','exec')
    return text

def install(peer,apply=False):
    host,caller,sha=TARGETS[peer]
    if os.environ.get('COMPUTERNAME')!=host:raise ValueError('host')
    folder=Path.home()/'.agent-peer-bridge'/peer
    cfg=json.loads((folder/'executor.json').read_text(encoding='utf-8-sig'))
    if cfg['callers'][caller]['permission']['sandbox']!='danger-full-access':
        raise ValueError('permission')
    app=folder/'source'/'apb'
    path=app/'executor.py'
    raw=path.read_bytes()
    if digest(raw)!=sha:raise ValueError('receiver version')
    code=patch(raw.decode('utf-8-sig').replace('\r\n','\n'),peer).encode()
    files={n:(HERE/n).read_bytes() for n in ('cd_direct.py','cd_adapter.py')}
    for n,data in files.items():compile(data,n,'exec')
    print('validated',peer,digest(code),{n:digest(v) for n,v in files.items()})
    if not apply:return
    backup=folder/'backups'/('cd-'+sha[:12])
    backup.mkdir(parents=True,exist_ok=True)
    out=backup/path.name
    if not out.exists():out.write_bytes(raw)
    if out.read_bytes()!=raw:raise ValueError('backup')
    dest=app/'cd_fixed'
    dest.mkdir(exist_ok=True)
    for name,data in files.items():
        f=dest/name
        if f.exists() and f.read_bytes()!=data:raise ValueError('adaptation already installed')
        if not f.exists():
            with f.open('xb') as stream:stream.write(data)
        if f.read_bytes()!=data:raise ValueError('copy')
    if path.read_bytes()!=raw:raise ValueError('version drift')
    temp=path.with_suffix('.cd-next')
    with temp.open('xb') as stream:stream.write(code)
    os.replace(temp,path)
    print('installed (reload required)',peer,digest(path.read_bytes()))
if __name__=='__main__':
    install(sys.argv[1],sys.argv[2:]==['--apply'])
