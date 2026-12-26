"""Test and atomically update opt-in helpers on a verified RPA node."""
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import uuid
import repair_install as install
import round_clock as clock

HERE=Path(__file__).resolve().parent
HOME=Path.home()
BASE=HOME/'.rpa-memory'
GUARD=HOME/'.rpa-clock'
BEGIN='<!-- rpa-round-clock-v1 -->'
END='<!-- /rpa-round-clock-v1 -->'
RULE=r"""## 回补执行与原单收尾（2026-12-25 生效，优先于旧的超时恢复规则）
仅适用于回补和相应修复。先核对原单、暂停、次数、进程、生产锁和定时冲突。初次排队不计，首次实际执行起同一缺口总计最多90分钟，核查、等待、重连、登录、普通回补最多3次、修复最多2轮、查询经验和回退共用最早截止。即使次数未用完也到期终止，禁止冷却重开、换编号或跨日续时。只读追原单与安全收尾可继续。不能凭静默、会话空闲、台账恢复强解锁或重派。
使用主控原编号和 episode。首次执行即调用 & "$HOME\.rpa-clock\guard.cmd" --episode 任务标识 --ref 原编号，如有主控截止追加 --until 带时区ISO时间。后续沿用同一标识，生产子命令在相同参数后加 -- 原程序及参数。只在本单子进程传 BACKFILL_NOT_AFTER，包括修复和记忆工具。严禁设置全局变量或改变定时任务。返回124立即停止。已有更早的业务、平台和安全收尾限制继续有效。每60秒记录实际页数、详情、文件或入库变化，连续300秒无进度查本单原作业、资源和日志。定时优先，独立性未证实则让行。
实际拖拽滑块失败按代码问题返回 access_failure=captcha、reason_code=slider_drag_failed，沿原单独占排查官方登录和页面识别，查实缺陷进入授权修复才按本机技能查共享经验。不得绕过平台验证。仅短信、人工验证或平台限制按原规则处理。平台明确账号密码错误立即停止，不试密码、不改凭据或代码。普通单不越权改码。
原单退出时如实返回实际作业、队列、锁、导出、写入、部署与回退证据。业务未明仍报未明。经验回传失败留本机补传，禁止由此延长执行或重复采集。"""


def merge(old):
    text=old.decode('utf8')
    if text.count(BEGIN)!=text.count(END) or text.count(BEGIN)>1:
        raise ValueError('clock markers')
    block=BEGIN+'\n'+RULE+'\n'+END
    if BEGIN not in text:
        return (text.rstrip()+'\n\n'+block+'\n').encode()
    if text.index(END)<text.index(BEGIN):
        raise ValueError('clock order')
    return (text[:text.index(BEGIN)]+block+text[text.index(END)+len(END):]).encode()


def projects(src):
    if src=='api':
        return []
    root=HOME/'.agent-peer-bridge'
    found=set()
    for folder in (src,src+'_code',src+'/deepseek-harness',*(['rpa-I','rpa-I/project-agent'] if src=='rpa_I' else [])):
        file=root/folder/'executor.json'
        if file.is_file():
            wk=json.loads(file.read_text('utf-8-sig')).get('workspaces',{}).get('rpa')
            if wk and Path(wk).is_absolute() and Path(wk).is_dir():
                found.add(Path(wk).resolve()/'AGENTS.md')
    if not found:
        raise ValueError('no registered workspace')
    return sorted(found)


def check(folder):
    # Exercise the actual executable twice, then refuse an expired retry.
    token=uuid.uuid4().hex
    stamp=clock.iso(time.time()+180)
    prefix=[sys.executable,'-B','-X','utf8',str(folder/'round_guard.py'),'--episode',token,'--ref',token]
    env=dict(os.environ)
    env.pop(clock.ENV,None)
    def run(args):
        return subprocess.run(prefix+args,capture_output=True,env=env,timeout=25)
    one=run(['--until',stamp])
    assert one.returncode==0 and json.loads(one.stdout)['deadline']==stamp
    test="import os;assert os.environ['BACKFILL_NOT_AFTER']=="+repr(stamp)
    for _ in range(2):
        assert run(['--',sys.executable,'-B','-c',test]).returncode==0
    assert run(['--until',clock.iso(time.time()-1)]).returncode==124
    assert run(['--',sys.executable,'-B','-c','pass']).returncode==124


def deploy(src,apply=False):
    cfg=json.loads((BASE/'node.json').read_text('utf-8-sig'))
    assert src in install.HOSTS and src==cfg['source'] and cfg['host']==install.HOSTS[src]==os.environ['COMPUTERNAME']
    assert (BASE/'repair_match.py').read_bytes()==(HERE/'repair_match.py').read_bytes()
    memory=(HERE/'repair_node.py').read_bytes()
    old=(BASE/'repair_node.py').read_bytes()
    assert old==memory or hashlib.sha256(old).hexdigest()=='eefe233cb72e4a43ae41a149d152526e806eb1a24244ac58b09d39a59047b78f'
    assert sys.flags.optimize==0
    def selftest(script,offline):
        r=subprocess.run([sys.executable,'-B','-X','utf8',str(script),'selftest']+(['--offline'] if offline else []),
                         capture_output=True,timeout=25)
        return json.loads(r.stdout)
    with tempfile.TemporaryDirectory() as td:
        staging=Path(td)
        for file in ('repair_node.py','repair_match.py'):
            (staging/file).write_bytes((HERE/file).read_bytes())
        for file in ('node.json','cache.json'):
            (staging/file).write_bytes((BASE/file).read_bytes())
        result=selftest(staging/'repair_node.py',False)
        assert result['mode'] in ('online','cache') and selftest(staging/'repair_node.py',True)['hit']==result['hit']
    check(HERE)
    cmd='@echo off\r\n"'+sys.executable+'" -B -X utf8 "%~dp0round_guard.py" %*\r\n'
    paths=projects(src)
    if src!='api':
        paths+=[HOME/'.codex/AGENTS.md']
        if (HOME/'.dsh/AGENTS.md').exists():
            paths.append(HOME/'.dsh/AGENTS.md')
    updates={GUARD/f:(HERE/f).read_bytes() for f in ('round_clock.py','round_guard.py')}
    updates[GUARD/'guard.cmd']=cmd.encode('ascii')
    updates[BASE/'repair_node.py']=memory
    baseline={f:f.read_bytes() if f.exists() else None for f in [*updates,*paths]}
    for f in paths:
        updates[f]=merge(baseline[f] or b'')
        assert merge(updates[f])==updates[f]
    record=[]
    if apply:
        with __import__('round_guard').exclusive(GUARD/'install'):
            try:
                for f,content in updates.items():
                    if (f.read_bytes() if f.exists() else None)!=baseline[f]:
                        raise RuntimeError('modified during deployment')
                    install.update(f,content,record)
                assert all(f.read_bytes()==v for f,v in updates.items())
                check(GUARD)
                assert selftest(BASE/'repair_node.py',True)['mode']=='cache'
            except BaseException:
                for entry in reversed(record):
                    f=Path(entry['path'])
                    if f.read_bytes()!=updates[f]:
                        continue
                    if baseline[f] is None:
                        f.unlink()
                    else:
                        install.update(f,baseline[f],[])
                raise
            finally:
                if record:
                    clock.atomic(GUARD/('release-'+uuid.uuid4().hex+'.json'),record)
    print(json.dumps(dict(host=cfg['host'],source=src,applied=apply,changed=len(record),rules=len(paths),
                          mode=result['mode'],guard=hashlib.sha256(updates[GUARD/'round_guard.py']).hexdigest()[:16],
                          memory=hashlib.sha256(memory).hexdigest()[:16])))


if __name__=='__main__':
    if sys.flags.optimize:raise RuntimeError('requires assertions')
    deploy(sys.argv[1],sys.argv[2:]==['apply'])
