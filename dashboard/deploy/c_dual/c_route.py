"""Private to C's receiver. The executor retains its own process and queue."""
import json
import os
import re
import sqlite3
import subprocess
import tempfile
import time
from contextlib import closing
from pathlib import Path

GLM = 'jindong/GLM-5.3-Flash-B'
GLM_SHORT = GLM.split('/')[1]  # AI Link model identifiers exclude slashes.
MODEL = 'model="' + GLM + '"'
BASE = 'https://cloud.fandow.com/gpt/company-system-jump/v1'
KEY = 'RPA_C_GLM_API_KEY'
PENDING = {}
OPENAI_ONLY_UNTIL = 1797523200  # 2026-12-18 00:00 Beijing.


def openai_only():
    return time.time() < OPENAI_ONLY_UNTIL


def configured_key():
    import tomllib
    path = Path.home() / '.cc-switch' / 'cc-switch.db'
    with closing(sqlite3.connect(path.as_uri()+'?mode=ro', uri=True, timeout=3)) as db:
        (row,) = db.execute("SELECT settings_config FROM providers WHERE app_type='codex' AND name='F-codex'").fetchall()
    cfg = json.loads(row[0])
    doc = tomllib.loads(cfg['config'])
    if doc['model'] != GLM or doc['model_providers'][doc['model_provider']]['base_url'] != BASE:
        raise ValueError('C provider changed')
    key = cfg['auth']['OPENAI_API_KEY']
    if not isinstance(key, str) or not key.strip():
        raise ValueError('C provider unavailable')
    return key


def primary(sid, item, argv, env, text):
    if openai_only() and item.get('model') in (None,'',GLM_SHORT,GLM):
        if MODEL not in argv or argv[argv.index(MODEL)-1]!='-c':
            raise ValueError('C model configuration changed')
        args=list(argv)
        args[args.index(MODEL)]='model="gpt-6.3-astra"'
        if '--model' in args:
            args[args.index('--model')+1]='gpt-6.3-astra'
        item['c_route']='openai'
        PENDING.pop(sid,None)
        return args,env
    if (item.get('model') == GLM_SHORT and MODEL in argv and argv[argv.index(MODEL)-1]=='-c'
            and '--model' in argv and argv[argv.index('--model')+1:argv.index('--model')+2]==[GLM_SHORT]):
        # Explicit GLM requests use the existing GLM provider, never the OpenAI endpoint.
        args = list(argv)
        args[args.index('--model')+1] = GLM
        route = glm_options(args, env)
        if not route:
            raise ValueError('C GLM provider unavailable')
        item['c_route'] = 'glm_explicit'
        return route
    if item.get('model') or MODEL not in argv or argv[argv.index(MODEL)-1] != '-c':
        return argv, env
    args = list(argv)
    args[args.index(MODEL)] = 'model="gpt-6.3-astra"'
    item['c_route'] = 'openai'
    PENDING[sid] = (item['turns'], list(argv), dict(env), text, item.get('native_id'))
    return args, env


def glm_options(argv, env):
    pos = argv.index(MODEL)
    try:
        key = configured_key()
    except (ValueError, KeyError, TypeError, OSError, sqlite3.Error):
        return None
    settings = ['model_provider="rpa_c_glm"', 'model_providers.rpa_c_glm.name="F-codex"',
                'model_providers.rpa_c_glm.wire_api="responses"',
                f'model_providers.rpa_c_glm.env_key="{KEY}"',
                f'model_providers.rpa_c_glm.base_url="{BASE}"']
    args = list(argv)
    args[pos+1:pos+1] = [arg for setting in settings for arg in ('-c',setting)]
    return args, dict(env, **{KEY:key})


def rejected_before_work(path):
    """Only a complete, failed first inference. Unknown events fail closed."""
    try:
        events = [json.loads(line) for line in path.read_text(encoding='utf-8').splitlines()]
        if not events or events[-1]['type'] != 'turn.failed':
            return False
        kinds = []
        for event in events:
            if event['type']=='item.completed' and event['item']['type']=='error':
                continue
            if event['type']!='error':
                kinds.append(event['type'])
        if kinds not in (['thread.started','turn.started','turn.failed'], ['turn.started','turn.failed']):
            return False
        reason = events[-1]['error']['message']
        return bool(re.search(r'(?i)(?:http|status|upstream_status)[^0-9]{0,12}(?:400|401|403|404|408|429|5\d\d)\b|'
                              r'model.{0,80}(?:not supported|not found|unavailable|at capacity)|rate limit|'
                              r'error sending request|stream disconnected before completion|'
                              r'connection (?:refused|reset)|timed out waiting for (?:response|stream)', reason))
    except (OSError, ValueError, KeyError, TypeError, IndexError):
        return False


def retry(owner, sid, item, code, process):
    ctx = PENDING.pop(sid,None)
    if (not ctx or openai_only() or process is None or code in (None,0) or item.get('stop_requested')
            or item['turns'] != ctx[0] or item.get('c_route') != 'openai'
            or item['pid']!=process.pid or process.poll()!=code):
        return False
    out_path = Path(item['logs'][-1])
    err_path = Path(item['stderr_log'])
    if not rejected_before_work(out_path):
        return False
    _, argv, env, text, native = ctx
    route = glm_options(argv, env)
    if not route:
        return False
    argv, env = route
    # Only the original process handle permits one handover. Restart cannot replay it.
    with tempfile.TemporaryFile() as prompt:
        prompt.write(text.encode())
        prompt.seek(0)
        for path in (out_path,err_path):
            with path.with_suffix(path.suffix+'.openai').open('xb') as snapshot:
                snapshot.write(path.read_bytes())
        item.update(native_id=native, pid=None, status='launching', launching=time.time(),
                    c_route='glm_after_openai', updated_at=time.time())
        owner.save()
        with out_path.open('wb') as out, err_path.open('wb') as err:
            group = (dict(creationflags=subprocess.CREATE_NEW_PROCESS_GROUP | subprocess.CREATE_NO_WINDOW)
                     if os.name=='nt' else dict(start_new_session=True))
            child = subprocess.Popen(argv,cwd=item['cwd'],env={**owner.backend.clean_env(),**env},
                                     stdin=prompt,stdout=out,stderr=err,**group)
        owner.processes[sid] = child
        item.pop('launching',None)
        item.update(pid=child.pid,status='running',updated_at=time.time())
        owner.save()
    return True


def instrument(source):
    # Keep the original C receiver, token handling, workspaces and caller rules.
    hook = '            process = subprocess.Popen(argv, cwd=item["cwd"], env={**self.backend.clean_env(), **extra_env},'
    resume = '                    self.processes.pop(sid, None)'
    if source.count(hook)!=1 or source.count(resume)!=1 or 'c_route' in source:
        raise ValueError('unexpected receiver layout')
    return source.replace(hook, '''            from apb import c_route
            argv, extra_env = c_route.primary(sid, item, argv, extra_env, text)
''' + hook).replace(resume, '''                    from apb import c_route
                    if c_route.retry(self, sid, item, code, process):
                        changed = True
                        continue
''' + resume)
