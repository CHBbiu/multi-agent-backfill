"""Check the RPA agents' Codex account quotas and send low-quota Feishu alerts.

Run in the project virtual environment with pywinpty 3.1.2 installed. The
scheduled task uses the signed-in Windows user's existing UU and Feishu sessions.
"""

import argparse
import base64
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
import gzip
import json
import logging
from logging.handlers import RotatingFileHandler
import math
import os
from pathlib import Path
from queue import Empty, Queue
import re
import subprocess
import sys
from threading import Thread
from time import monotonic, sleep, time
from uuid import NAMESPACE_URL, uuid4, uuid5


ROOT = Path(__file__).resolve().parents[1]
PROBE = Path(__file__).with_name('agent_quota_probe.ps1')
LOCAL_CONFIG = ROOT / 'config' / 'local'
RUNTIME = ROOT / 'dashboard' / 'runtime' / 'agent-quota-watch'
CLOSE_QUEUE = RUNTIME / 'pending-terminal-close'
BEIJING = timezone(timedelta(hours=8), 'Asia/Shanghai')
THRESHOLD = 10
TASK_NAME = 'RPA-Agent-Quota-Watch'
DEVICES = {
    'C': ('DESKTOP-HILFQI0', 'rpa_C'),
    'D': ('DESKTOP-EEOIIBE', 'rpa_D'),
    'G': ('DESKTOP-FIAHSIL', 'rpa_G'),
    'H': ('DESKTOP-UG3H5KK', 'rpa_H'),
    'I': ('SC-202603071142', 'rpa-I'),
}
ANSI = re.compile(r'\x1b\][^\x07\x1b]*(?:\x07|\x1b\\)|\x1b\[[0-?]*[ -/]*[@-~]|\x1b[@-_]')
PS_PROMPT = re.compile(r'\bPS\s*[A-Za-z]:\\[^>\r\n]*>')


def json_file(path):
    return json.loads(path.read_text(encoding='utf-8-sig'))


def run_command(args, *, timeout=35, **kwargs):
    return subprocess.run(args, capture_output=True, stdin=subprocess.DEVNULL,
                          creationflags=getattr(subprocess, 'CREATE_NO_WINDOW', 0),
                          encoding='utf-8', errors='replace', timeout=timeout, **kwargs)


def device_inventory(exe):
    result = run_command([exe, 'device', 'ls', '--json'], timeout=12)
    if result.returncode:
        raise RuntimeError('UU inventory command failed')
    payload = json.loads(result.stdout)
    if payload.get('success') is not True:
        raise RuntimeError('UU inventory unavailable')
    return payload['data']['items']


def _terminal_list(prefix, host):
    """Only a complete inventory for the requested device can prove absence."""
    result = run_command(prefix + ['ls', '--json'], timeout=35)
    if result.returncode:
        raise RuntimeError(f'UU list exit {result.returncode}')
    payload = json.loads(result.stdout)
    data = payload['data']
    items = data['items']
    if (payload['success'] is not True or not isinstance(items, list)
            or type(data['total']) is not int or data['total'] != len(items)):
        raise ValueError('incomplete UU list')
    found = {}
    for row in items:
        name = row['name']
        if (not isinstance(name, str) or not name or name in found
                or str(row['deviceId']) != prefix[3] or row['deviceName'] != host):
            raise ValueError('invalid UU terminal identity')
        found[name] = row
    return found


def _save_close(path, record):
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_suffix('.tmp')
        tmp.write_text(json.dumps(record), encoding='utf-8')
        os.replace(tmp, path)
    except OSError:
        # Still try the actual close and inventory when local storage is unavailable.
        logging.exception('Cannot persist UU close for %s', path.name)


def close_terminal(exe, device, session, *, pending=None):
    """Close only our random session. On uncertain transport, re-list before retrying."""
    if not re.fullmatch(r'[A-Za-z0-9_][A-Za-z0-9_-]*[0-9a-f]{12}', session):
        raise ValueError('unexpected UU session name')
    host = device['deviceName']
    prefix = [exe, 'term', '-d', str(device['deviceId'])]
    path = CLOSE_QUEUE / (session + '.json')
    record = pending or dict(deviceId=prefix[3], deviceName=host, session=session)
    # A killed worker must leave a recoverable record. The sweeper skips live closes.
    record['retryAfter'] = time() + 210
    _save_close(path, record)
    kill = pending is None
    attempts = 0
    for poll in range(3):
        if poll:
            sleep(2 ** poll)
        if kill:
            attempts += 1
            try:
                reply = run_command(prefix + ['kill', session, '--json'], timeout=35)
                if reply.returncode:
                    logging.warning('UU close exit %s %s %s', reply.returncode, host, session)
            except (OSError, subprocess.TimeoutExpired):
                logging.warning('UU close response unavailable %s %s', host, session)
        kill = False
        try:
            rows = _terminal_list(prefix, host)
        except (OSError, subprocess.TimeoutExpired, RuntimeError, ValueError, KeyError, TypeError) as exc:
            logging.warning('UU close check unavailable %s %s %s', host, session, type(exc).__name__)
            continue
        if session not in rows:
            try:
                path.unlink(missing_ok=True)
            except OSError:
                logging.exception('Cannot retire UU close record %s', path.name)
            logging.info('UU terminal confirmed absent %s %s', host, session)
            return True
        row = rows[session]
        created = row.get('createdAt')
        if (row.get('shell') != 'powershell' or not created
                or created != record.get('createdAt', created)):
            logging.error('UU session identity changed, not closing %s %s', host, session)
            break
        if 'createdAt' not in record:
            record['createdAt'] = created
            _save_close(path, record)
        if attempts >= 2:
            break
        kill = True
    record['retryAfter'] = time()
    _save_close(path, record)
    logging.warning('UU terminal close still pending %s %s', host, session)
    return False


def retry_terminal_closes(exe, devices):
    """Reconcile one outstanding close per tick, even if no business jobs are due."""
    due = []
    for path in CLOSE_QUEUE.glob('*.json'):
        try:
            record = json_file(path)
            if record['retryAfter'] > time():
                continue
            matches = [d for d in devices if str(d['deviceId']) == record['deviceId']
                       and d['deviceName'] == record['deviceName'] and d['isOnline'] is True]
            if len(matches) != 1 or record['session'] != path.stem:
                continue
            due.append((record['retryAfter'], path.stem, matches[0], record))
        except (OSError, ValueError, KeyError, TypeError):
            logging.exception('Invalid UU close record %s', path.name)
    if due:
        _, session, device, record = min(due)
        close_terminal(exe, device, session, pending=record)


def terminal_json(exe, device, code, arguments='', timeout=80, *, keep_pending=False, session_prefix='quota-watch-',
                  paced_frames=False):
    """Send a fixed probe through a short-lived, named UU PowerShell terminal."""
    from winpty import Backend, PtyProcess

    nonce = uuid4().hex[:12]
    session = session_prefix + nonce
    if not re.fullmatch(r'[A-Za-z0-9_][A-Za-z0-9_-]*', session):
        raise ValueError('unsafe UU session name')
    prefix = [exe, 'term', '-d', str(device['deviceId'])]
    argv = prefix + ['new', session, '--shell', 'powershell']
    chunks = Queue()
    packed = base64.b64encode(gzip.compress(code.encode('utf-8'))).decode('ascii')
    # Long replies can lose full lines when a UU terminal repaints during a scroll.
    # Keep each line below 80 columns and yield between groups. All frames are required.
    frame_size = 44 if paced_frames else 64
    pause = 'if($n%6 -eq 0){Start-Sleep -Milliseconds 90}' if paced_frames else ''
    command = (
        f"$b=[IO.MemoryStream]::new([Convert]::FromBase64String('{packed}'));"
        '$r=[IO.StreamReader]::new([IO.Compression.GZipStream]::new($b,[IO.Compression.CompressionMode]::Decompress));'
        f'$j=& ([scriptblock]::Create($r.ReadToEnd())) {arguments};'
        '$s=[Convert]::ToBase64String([Text.Encoding]::UTF8.GetBytes([string]$j));'
        f"$m='Q{nonce}';"
        f'$n=0;for($i=0;$i -lt $s.Length;$i+={frame_size}){{'
        f"Write-Output ($m+':'+$n+':'+$s.Substring($i,[Math]::Min({frame_size},$s.Length-$i))+':');$n++;{pause}}};"
        "Write-Output ($m+'!'+$n+'!')\r"
    )
    process = PtyProcess.spawn(subprocess.list2cmdline(argv), dimensions=(100 if paced_frames else 30, 160), backend=Backend.ConPTY)

    def read_output():
        try:
            while True:
                data = process.read(4096)
                if data:
                    chunks.put(data)
        except (EOFError, OSError):
            pass
        finally:
            chunks.put(None)

    Thread(target=read_output, daemon=True).start()
    deadline = monotonic() + timeout
    text = ''
    sent = False
    received = False
    try:
        while monotonic() < deadline:
            try:
                data = chunks.get(timeout=max(0, deadline - monotonic()))
            except Empty:
                break
            if data is None:
                break
            text = (text + data)[-(262144 if paced_frames else 65536):]
            plain = ANSI.sub('', text)
            if not sent and PS_PROMPT.search(plain):
                sent = True
                process.write(command)
            end = re.search(rf'Q{nonce}!(\d+)!', plain)
            if end:
                frames = dict(re.findall(rf'Q{nonce}:(\d+):([A-Za-z0-9+/=]+):', plain))
                keys = [str(i) for i in range(int(end.group(1)))]
                if all(key in frames for key in keys):
                    decoded = json.loads(base64.b64decode(''.join(frames[key] for key in keys), validate=True))
                    received = True
                    return decoded
        raise TimeoutError('UU terminal probe did not return a result' if sent else 'UU terminal unavailable')
    finally:
        try:
            process.close(force=True)
        except OSError:
            logging.warning('Could not close local UU client %s', session)
        finally:
            if keep_pending and sent and not received:
                logging.warning('UU reply not confirmed, preserving remote session %s', session)
            # Preserve J's original execution receipt even when cleanup must continue.
            elif not close_terminal(exe, device, session) and not (keep_pending and received):
                raise RuntimeError(f'UU terminal closure unconfirmed: {session}')


def check_device(exe, name, executor, inventory):
    from dashboard.uu_fallback import unique_device
    device = unique_device(name, inventory, require_online=False)
    if device is None:
        return {'error': 'device_mapping_unavailable'}
    if device.get('isOnline') is not True:
        return {'error': 'device_offline'}
    arguments = f"-ExpectedHost '{name}' -CodexExecutor '{executor}'"
    try:
        code = PROBE.read_text(encoding='utf-8-sig')
        try:
            return terminal_json(exe, device, code, arguments)
        except TimeoutError:
            logging.warning('Retrying the quota check after a UU timeout on %s', name)
            return terminal_json(exe, device, code, arguments)
    except (ImportError, OSError, RuntimeError, ValueError) as exc:
        return {'error': 'remote_probe_failed', 'detail': type(exc).__name__}


def check_local():
    try:
        result = run_command(['powershell.exe', '-NoProfile', '-NonInteractive', '-File', str(PROBE)])
        return json.loads(result.stdout) if result.returncode == 0 else {'error': 'local_probe_failed'}
    except (OSError, ValueError, subprocess.TimeoutExpired):
        return {'error': 'local_probe_failed'}


def window_label(minutes, kind):
    if type(minutes) is int and minutes > 0:
        for duration, unit in ((1440, '天'), (60, '小时'), (1, '分钟')):
            if minutes % duration == 0:
                return f'{minutes // duration} {unit}'
    return kind


def codex_rows(agent, response):
    rows = []
    codex = response.get('codex', response)
    for window in codex.get('windows') or []:
        used = window.get('used')
        if type(used) not in (float, int) or not math.isfinite(used) or used < 0:
            continue
        label = window_label(window.get('minutes'), window.get('kind'))
        rows.append(dict(agent=agent, service='Codex', limit=window.get('id') or 'codex',
                         window=label, remaining=max(0, 100 - used), reset=window.get('reset')))
    if rows:
        return rows
    failure = dict(agent=agent, service='Codex', error=codex.get('error', 'quota_unavailable'))
    if codex.get('detail'):
        failure['detail'] = codex['detail']
    return [failure]


def alert_body(rows, now):
    lines = []
    for row in rows:
        remaining = row.get('remaining')
        if remaining is None or remaining > THRESHOLD:
            continue
        label = f"{row['agent']} · {row['service']} · {row['limit']}"
        if row.get('window'):
            label += f" / {row['window']}"
        detail = f'{remaining:g}%'
        reset = row.get('reset')
        if type(reset) is int and 0 < reset < 253402272000:
            detail += f"，{datetime.fromtimestamp(reset, BEIJING):%m-%d %H:%M} 重置"
        lines.append(f'• {label} 剩余 {detail}')
    if lines:
        return '\n'.join([f'Agent 额度告警｜{now:%Y-%m-%d %H:%M} 北京时间', *lines])
    return ''


def send_alert(body, now, *, dry_run=False):
    config = json_file(LOCAL_CONFIG / 'unknown-watch.json')
    key = uuid5(NAMESPACE_URL, f'agent-quota-watch:{now.date()}').hex
    command = [config['lark_node'], config['lark_entry'], 'im', '+messages-send', '--as', 'bot',
               '--user-id', config['recipient'], '--text', body, '--idempotency-key', key]
    if dry_run:
        command.append('--dry-run')
    result = run_command(command, timeout=40)
    if result.returncode:
        raise RuntimeError(f'Feishu CLI exited with code {result.returncode}')
    if dry_run:
        return 'dry-run'
    reply = json.loads(result.stdout)
    receipt = (reply.get('data') or {}).get('message_id') or reply.get('message_id')
    if not receipt:
        raise RuntimeError('Feishu did not return a message ID')
    return receipt


def scheduled_task():
    if os.name != 'nt':
        raise RuntimeError('The quota watch schedule uses Windows Task Scheduler')
    command = r'''
$ErrorActionPreference = 'Stop'
if ((Get-TimeZone).Id -ne 'China Standard Time') { throw 'Expected Windows time zone China Standard Time' }
$identity = [Security.Principal.WindowsIdentity]::GetCurrent().Name
$action = New-ScheduledTaskAction -Execute $env:AGENT_QUOTA_WATCH_PYTHON -Argument ('"' + $env:AGENT_QUOTA_WATCH_SCRIPT + '" --scheduled') -WorkingDirectory $env:AGENT_QUOTA_WATCH_ROOT
$trigger = New-ScheduledTaskTrigger -Daily -At 18:00
$principal = New-ScheduledTaskPrincipal -UserId $identity -LogonType Interactive
$settings = New-ScheduledTaskSettingsSet -MultipleInstances IgnoreNew -StartWhenAvailable -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -ExecutionTimeLimit (New-TimeSpan -Minutes 8)
Register-ScheduledTask -Force -TaskName 'RPA-Agent-Quota-Watch' -Action $action -Trigger $trigger -Principal $principal -Settings $settings | Out-Null
$task = Get-ScheduledTask -TaskName 'RPA-Agent-Quota-Watch'
$info = Get-ScheduledTaskInfo -TaskName $task.TaskName
[pscustomobject]@{name=$task.TaskName; state=[string]$task.State; start=$task.Triggers[0].StartBoundary; next=$info.NextRunTime.ToString('yyyy-MM-dd HH:mm:ss')} | ConvertTo-Json -Compress
'''
    pythonw = Path(sys.executable).with_name('pythonw.exe')
    env = dict(os.environ, AGENT_QUOTA_WATCH_PYTHON=str(pythonw), AGENT_QUOTA_WATCH_SCRIPT=str(Path(__file__).resolve()),
               AGENT_QUOTA_WATCH_ROOT=str(ROOT))
    result = run_command(['powershell.exe', '-NoProfile', '-NonInteractive', '-Command', command], env=env)
    if result.returncode:
        raise RuntimeError(result.stderr.strip() or f'Unable to register {TASK_NAME}')
    print(result.stdout.strip())


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument('--install', action='store_true', help='Register the 18:00 Beijing-time Windows schedule')
    mode.add_argument('--dry-run', action='store_true', help='Check the actual quotas and preview any alerts without sending')
    mode.add_argument('--scheduled', action='store_true', help='Run a check and log the result for Task Scheduler')
    args = parser.parse_args()
    if args.install:
        scheduled_task()
        return 0

    RUNTIME.mkdir(parents=True, exist_ok=True)
    log = RotatingFileHandler(RUNTIME / 'check.log', maxBytes=1_000_000, backupCount=3, encoding='utf-8')
    logging.basicConfig(handlers=[log], level=logging.INFO)
    now = datetime.now(BEIJING)
    uu_exe = json_file(LOCAL_CONFIG / 'tailscale.json')['uu_cli']
    try:
        inventory = device_inventory(uu_exe)
    except (OSError, RuntimeError, ValueError, subprocess.TimeoutExpired):
        inventory = []
        logging.warning('UU inventory unavailable')
    with ThreadPoolExecutor(max_workers=3) as pool:
        local = pool.submit(check_local)
        remote = {agent: pool.submit(check_device, uu_exe, host, executor, inventory)
                  for agent, (host, executor) in DEVICES.items()}
        checks = {'本机': local.result(), **{agent: future.result() for agent, future in remote.items()}}
    rows = [row for agent, response in checks.items() for row in codex_rows(agent, response)]
    report = dict(checked_at=now.isoformat(), agents=rows)
    body = alert_body(rows, now)
    if body and args.dry_run:
        report['alert_preview'] = body
    if body and not args.dry_run:
        try:
            report['alert_receipt'] = send_alert(body, now)
        except (OSError, RuntimeError, ValueError, subprocess.TimeoutExpired) as exc:
            report['alert_error'] = str(exc) if isinstance(exc, RuntimeError) else type(exc).__name__
    logging.info('%s', json.dumps(report, ensure_ascii=False))
    if not args.scheduled:
        print(json.dumps(report, ensure_ascii=False, indent=2))
    return int('alert_error' in report)


if __name__ == '__main__':
    sys.path.insert(0, str(ROOT))
    sys.exit(main())
