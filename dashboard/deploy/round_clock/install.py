"""Generate candidates and verify their preimages. Separate install step, per-file rollback."""
from pathlib import Path
import os,sys,json,subprocess,shutil,uuid,contextlib,time,hashlib
from adapt import sha,change
from datetime import datetime,timezone
import round_clock as clock
here=Path(__file__).resolve().parent
cfg=json.loads((Path.home()/'.rpa-memory/node.json').read_text('utf8'))
node=cfg['source'][-1]
if os.environ['COMPUTERNAME']!=cfg['host']:raise RuntimeError('identity mismatch')
manifest=json.loads((here/'manifest.json').read_text('utf8'))[node]
home=Path.home()/'.rpa-clock'/'clock-20261224'
module=here/'round_clock.py'
before=home/'original'
after=home/'candidate'
for p in (before,after):p.mkdir(parents=True,exist_ok=True)

def stage():
    for name,(src,original,target) in manifest.items():
        src=Path(src)
        if src.is_symlink() or not src.is_file():raise ValueError('unexpected source')
        b=src.read_bytes()
        if sha(b)!=original:raise ValueError('source drift '+name)
        save=before/name
        if not save.exists():save.write_bytes(b)
        if save.read_bytes()!=b:raise ValueError('existing backup mismatch')
        a=change(name,b)
        if sha(a)!=target:raise ValueError('candidate drift')
        (after/name).write_bytes(a)
    shutil.copyfile(module,after/'_rpa_clock_v1.py')
    shutil.copyfile(here/'manifest.json',home/'manifest.json')
    now=time.time()
    end=clock.begin({'task_deadline':now+1800})
    assert abs(end-now-1800)<1
    assert clock.begin({'_backfill_end':end,'task_deadline':now+3500})==end
    assert clock.window(0,2100,2100,5400,0)
    assert not clock.window(30,4000,2100,2100,30)
    m=clock.Monitor(end,directory=home/'tests')
    m.last-=301
    assert m.sample()['status']=='diagnose'
    m.progress('page',1)
    assert m.sample()['status']=='watch'
    os.environ[clock.ENV]=clock.iso(now-10)
    try:
        clock.run([sys.executable,'-c','pass'],timeout=900)
    except subprocess.TimeoutExpired:pass
    else:raise AssertionError('expired child launched')
    os.environ[clock.ENV]=clock.iso(now+1800)
    for _ in range(2):
        proc=clock.run([sys.executable,'-B','-c','import os;print(os.environ["BACKFILL_NOT_AFTER"])'],capture_output=True,timeout=1)
        assert proc.returncode==0 and proc.stdout.decode().strip()==os.environ[clock.ENV]
    del os.environ[clock.ENV]
    if node=='D':
        check_d()
    (home/'tested').write_text(sha(module.read_bytes()+ (here/'manifest.json').read_bytes()),encoding='ascii')
    print('STAGED',node,len(manifest),'OK',flush=True)

def check_d():
    root=Path(manifest['d_invitation_backfill.py'][0]).parents[1]
    py=root/'.venv/Scripts/python.exe'
    code=r"""import sys,unittest,time,os
import scripts
scripts.__path__=[sys.argv[1],*scripts.__path__]
from scripts import d_invitation_backfill as d
from datetime import datetime,timezone,timedelta
from types import SimpleNamespace
from unittest.mock import patch
assert d.MIN_WINDOW+d.MARGIN==2100
assert d.LIMIT==5400
day=d.current_us_day(d.utc_now())
def check(seconds):
    req=SimpleNamespace(business_day=day,ledger_id=1,check=True,not_after=datetime.now(timezone.utc)+timedelta(seconds=4800))
    with patch.object(d,'scope_row'),patch.object(d,'check_pending'),patch.object(d,'session_endpoint'),patch.object(d,'safe_window',side_effect=seconds):
        return d.run(req)
for seq in ([120],[1949],[3000,1949]):
    try:check(seq)
    except d.WaitForWindow:pass
    else:raise AssertionError(seq)
assert check([3000,3000])['max_capture_seconds']>2700
now=datetime.now(timezone.utc)
b=d.time_bounds(now+timedelta(seconds=2400),now+timedelta(seconds=2100),1600,6)
assert 1500 < d.phase_seconds(b,'capture') <=1600
# The existing cleanup fixture assumes 1,000 s available. Give just that
# fixture an admissible slot in memory. Short slots are tested separately above.
import tests.test_d_backfill_cleanup as cleanup
from pathlib import Path
src=Path(cleanup.__file__).read_text('utf-8-sig')
import re
src,count=re.subn(r"('safe_window',\s*return_value=)1000",lambda m:m[1]+'3000',src)
assert count==1
exec(compile(src,cleanup.__file__,'exec'),vars(cleanup))
suite=unittest.defaultTestLoader.loadTestsFromNames(['tests.test_d_invitation_portal','tests.test_d_backfill_cleanup','tests.test_tiktok_target_invitation'])
r=unittest.TextTestRunner().run(suite)
sys.exit(not r.wasSuccessful())
"""
    p=subprocess.run([str(py),'-B','-X','utf8','-c',code,str(after)],cwd=root,
        capture_output=True,timeout=180)
    (home/'d-test.log').write_bytes(p.stdout+p.stderr)
    if p.returncode:raise RuntimeError('D isolated tests failed: see d-test.log')
    print('D-TEST',p.stderr.decode('utf8','replace')[-70:])

def swap(path,content):
    tmp=path.with_name('.clock-'+uuid.uuid4().hex)
    try:
        tmp.write_bytes(content)
        os.replace(tmp,path)
    finally:tmp.unlink(missing_ok=True)

def deploy(names):
    if node=='I':raise ValueError('use approved I update tool')
    if (home/'tested').read_text()!=sha(module.read_bytes()+ (here/'manifest.json').read_bytes()):raise ValueError('retest')
    with contextlib.ExitStack() as stack:
        if node=='D':
            root=Path(manifest['d_invitation_backfill.py'][0]).parents[1]
            if Path(sys.prefix).resolve()!=(root/'.venv').resolve():raise RuntimeError('require D venv')
            sys.path.insert(0,str(root))
            from service.process_lock import ziniao_store_lock
            from service.tiktok_target_invitation_sync import STORE_ID
            stack.enter_context(ziniao_store_lock(STORE_ID))
        if 'run_financial_cash_flow.py' in names:
            root=Path(manifest['run_financial_cash_flow.py'][0]).parent
            sys.path.insert(0,str(root))
            from src.main.python.crawler.pdd.common.financial_lock import exclusive_file_lock,LOCK_DIRECTORY
            for lock in ('batch.lock','browser-global.lock','range.lock'):
                stack.enter_context(exclusive_file_lock(LOCK_DIRECTORY/lock))
        applied=[]
        try:
            for name in names:
                src,old,new=manifest[name]
                p=Path(src)
                lib=p.with_name('_rpa_clock_v1.py')
                if lib.exists() and lib.read_bytes()!=module.read_bytes():raise RuntimeError('library drift')
                if not lib.exists():swap(lib,module.read_bytes())
                if sha(p.read_bytes())==new:continue
                if sha(p.read_bytes())!=old or sha((before/name).read_bytes())!=old or sha((after/name).read_bytes())!=new:
                    raise ValueError('drift '+name)
                swap(p,(after/name).read_bytes())
                applied.append((p,new))
                if sha(p.read_bytes())!=new:raise RuntimeError('verify')
        except Exception:
            for p,new in reversed(applied):
                if sha(p.read_bytes())==new:swap(p,(before/p.name).read_bytes())
            raise
        print('VERIFIED',node,','.join(names),flush=True)

if __name__=='__main__':
    if sys.argv[1:] == ['stage']: stage()
    elif sys.argv[1]=='install':deploy(sys.argv[2:])
    else:raise ValueError('unknown action')
