"""Render a reviewable diff against the verified installed revision, never guessed versions."""
from pathlib import Path
import ast
import hashlib

def sha(b):
    return hashlib.sha256(b).hexdigest()

def change(name, raw):
    eol='\r\n' if b'\r\n' in raw else '\n'
    old=raw.decode('utf-8-sig').replace('\r\n','\n')
    code=old
    def replace(a,b,n=1):
        nonlocal code
        if code.count(a)!=n:raise ValueError(f'{name} incompatible anchor {a[:45]} ({code.count(a)})')
        code=code.replace(a,b)
    if name=='worker.py':
        replace('started_at=UTC_TIMESTAMP(3)', 'started_at=COALESCE(started_at,UTC_TIMESTAMP(3))')
        replace('def _set_running(conn, job, worker_id):', '''def _set_running(conn, job, worker_id):
    job['_backfill_end'] = _clock.begin(job)''')
        replace('deadline = monotonic() + 90 * 60',"""end = _clock.begin(job)
    job['_backfill_end'] = end
    deadline = monotonic() + end - _clock.time.time()""")
        replace("process = subprocess.Popen(args, cwd=config['root'],", """if end <= _clock.time.time()+30:
        return None, True
    process = subprocess.Popen(args, cwd=config['root'],
                               env=dict(_clock.os.environ, BACKFILL_NOT_AFTER=_clock.iso(end)),""")
        replace("min(12, deadline - monotonic())","min(12, deadline - monotonic(), end - _clock.time.time())")
        replace("if monotonic() >= deadline:","if monotonic() >= deadline or _clock.time.time() >= end:")
    elif name=='d_invitation_backfill.py':
        replace('LIMIT = 600','LIMIT = _clock.LIMIT')
        replace('MIN_WINDOW = 120','MIN_WINDOW = 2100 - MARGIN')
        replace('MAX_PUBLISH = 90','MAX_PUBLISH = LIMIT')
        replace('from service.d_backfill_worker import CLEANUP_SECONDS,','from service.d_backfill_worker import time_bounds, phase_seconds, CLEANUP_SECONDS,')
        replace('    day = args.business_day\n    route = routes()[ROUTE]',"""    day = args.business_day
    args.not_after = datetime.fromtimestamp(_clock.cutoff(args.not_after.timestamp()), BJ)
    route = routes()[ROUTE]""")
        replace("    if info['busy'] is not False:", """    next_trigger = datetime.fromisoformat(info['next'])
    usable = min(not_after, bounds, next_trigger)
    safe_window.last = dict(required_seconds=MIN_WINDOW + MARGIN,
                            available_seconds=max(0, int((usable-utc_now()).total_seconds())),
                            next_trigger=next_trigger.isoformat(), busy=bool(info['busy']))
    if info['busy'] is not False:""")
        replace("end = min(not_after, bounds, datetime.fromisoformat(info['next'])) - timedelta(seconds=MARGIN)",
                "end = usable - timedelta(seconds=MARGIN)")
        replace("        ack = result('wait', str(exc), observation_only=True)",
                "        ack = result('wait', str(exc), observation_only=True, window=getattr(safe_window,'last',None))")
        replace("        directory.mkdir(parents=True, exist_ok=False)", """        safe_end = utc_now() + timedelta(seconds=seconds)
        directory.mkdir(parents=True, exist_ok=False)""")
        replace("            save_json(directory / 'request.json', request)", """            request.update(time_bounds(args.not_after,safe_end,capture_seconds,EXIT_MARGIN))
            request['capture_until'] = min(datetime.fromisoformat(request['capture_until']),
                safe_end-timedelta(seconds=MIN_PUBLISH+CLEANUP_SECONDS+2*EXIT_MARGIN)).isoformat()
            save_json(directory / 'request.json', request)""")
        replace("stage_capture(directory, day, request['seconds'])",
                "stage_capture(directory, day, phase_seconds(request,'capture',request['seconds']) if 'window_end' in request else request['seconds'])")
        replace("""        rows, verified = collect(portal, lambda record: stream.write(json.dumps(record) + '\\n'),
                                 deadline=time.monotonic() + seconds)""",
        """        with _clock.Monitor(_clock.time.time()+seconds, kind='invitation') as monitor:
            original_progress = getattr(portal, 'progress', None)
            completed = 0
            seen = set()
            def progress(label):
                nonlocal completed
                if original_progress:
                    original_progress(label)
                if label not in seen and ('completed_page=' in label or 'detail completed=' in label):
                    seen.add(label)
                    completed += 1
                    monitor.progress('detail' if 'detail completed=' in label else 'page', completed)
            portal.progress = progress
            rows, verified = collect(portal, lambda record: stream.write(json.dumps(record) + '\\n'),
                                     deadline=time.monotonic() + seconds)""")
    elif name=='executor.py':
        replace('            process = subprocess.Popen(', """            _end = _clock.cutoff() if _clock.ENV in child_env else None
            if _end is not None:
                _clock.available(_end, 30)
            process = subprocess.Popen(""")
        replace('process.wait(timeout=task.timeout_seconds)', 'process.wait(timeout=task.timeout_seconds if _end is None else _clock.available(_end,30))')
    elif name=='backfill_order_tables.py':
        replace('    queue_wait_seconds = round(time.perf_counter() - queue_clock, 3)',"""    # The dedicated CLI has acquired the production lock. Bind once for all slices.
    _prior = os.environ.get('RPA_C_BACKFILL_UNTIL')
    _end = _clock.cutoff(float(_prior) if _prior is not None else None)
    os.environ[_clock.ENV] = _clock.iso(_end)
    os.environ['RPA_C_BACKFILL_UNTIL'] = str(_end)
    queue_wait_seconds = round(time.perf_counter() - queue_clock, 3)""")
        replace('subprocess.run(retry_command,','_clock.run(retry_command, artifact=retry_log,')
    elif name=='run_financial_cash_flow.py':
        replace('subprocess.run(command, cwd=ROOT, timeout=args.timeout,','_clock.run(command, artifact=checkpoint, cwd=ROOT, timeout=args.timeout,')
        replace('subprocess.run(repeat_command, cwd=ROOT, timeout=args.timeout,','_clock.run(repeat_command, artifact=repeat_file, cwd=ROOT, timeout=args.timeout,')
        replace("reason=f'超过单账号 {args.timeout} 秒上限'", "reason=('整轮剩余时间不足' if _clock.ENV in _clock.os.environ else f'超过单账号 {args.timeout} 秒上限')")
        replace('    for number, account in enumerate(selected, 1):',"""    for number, account in enumerate(selected, 1):
        if _clock.ENV in _clock.os.environ:
            _clock.available(_clock.cutoff(), 30)""")
    elif name=='backfill_wechat_purchase_audience_daily.py':
        replace('subprocess.run(command, cwd=ROOT, timeout=TASK_TIMEOUT_SECONDS)','_clock.run(command, cwd=ROOT, timeout=TASK_TIMEOUT_SECONDS)')
    elif name=='repair_rpa_i_failures.py':
        replace('completed = subprocess.run(\n                    argv,','completed = _clock.run(\n                    argv, artifact=log_path,')
    elif name=='run.py':
        replace('process = subprocess.run(command, cwd=cwd, env=environment,','process = _clock.run(command, artifact=stdout_path, cwd=cwd, env=environment,')
    elif name=='xhs_aftersale_daily.py':
        replace('return subprocess.run(\n        command, cwd=PROJECT_ROOT','return _clock.run(\n        command, cwd=PROJECT_ROOT')
    else:raise ValueError(name)
    # Versioned sibling, independent of cwd and the Python module search path.
    tree=ast.parse(code)
    first=next(x for x in tree.body if not isinstance(x,ast.Expr) and getattr(x,'module',None)!='__future__')
    lines=code.splitlines(True)
    lines.insert(first.lineno-1, """# RPA round clock v1
import runpy as _clock_runpy
from pathlib import Path as _ClockPath
from types import SimpleNamespace as _ClockNS
_clock = _ClockNS(**_clock_runpy.run_path(str(_ClockPath(__file__).with_name('_rpa_clock_v1.py'))))
""")
    out=''.join(lines)
    if name=='executor.py':
        # Static import lets PyInstaller discover the sibling inside its archive.
        out=out.replace("_clock = _ClockNS(**_clock_runpy.run_path(str(_ClockPath(__file__).with_name('_rpa_clock_v1.py'))))",
                        "from collector_center import _rpa_clock_v1 as _clock")
    compile(out,name,'exec')
    return (b'\xef\xbb\xbf' if raw.startswith(b'\xef\xbb\xbf') else b'')+out.replace('\n',eol).encode()
