"""Execution-side deadline journal. Never run a scheduler or release a business lock."""
import argparse
import contextlib
import json
import math
import os
import re
import subprocess
import sys
import time
from pathlib import Path
import round_clock as clock

HOME = Path.home()/'.rpa-clock'/'episodes'
RESERVED = re.compile(r'(?:deadline|writer|con|prn|aux|nul|com[0-9]|lpt[0-9])',re.I)


def key(value):
    if not re.fullmatch(r'[a-zA-Z0-9_-]{1,120}', value) or RESERVED.fullmatch(value):
        raise ValueError('invalid scope')
    return value


@contextlib.contextmanager
def exclusive(folder):
    import msvcrt
    folder.mkdir(parents=True, exist_ok=True)
    with (folder/'writer.lock').open('a+b') as stream:
        stream.seek(0)
        msvcrt.locking(stream.fileno(), msvcrt.LK_NBLCK, 1)
        try:
            yield
        finally:
            stream.seek(0)
            msvcrt.locking(stream.fileno(), msvcrt.LK_UNLCK, 1)


def _prior_children(folder):
    """Our writer lock can disappear on a crash while the direct child survives."""
    for path in folder.glob('*.json'):
        if path.name.casefold()=='deadline.json':
            continue
        child=json.loads(path.read_text('utf8'))
        if child.get('state')!='exited' or child.get('ref',path.stem)!=path.stem:
            raise RuntimeError('check previous child before retrying')
        if child.get('expired') or child.get('returncode')==124:
            raise subprocess.TimeoutExpired('backfill',0)


def _remaining(end, tick_end):
    left=min(end-time.time(),tick_end-time.monotonic())
    if left<=0 or not math.isfinite(left):
        raise subprocess.TimeoutExpired('backfill',0)
    return left


def claim(folder, ref, limit=None):
    """Called under the per-episode lock. Never extend an earlier limit."""
    key(ref)
    path=folder/'deadline.json'
    tick=time.monotonic()
    wall=time.time()
    tick_end=tick+clock.LIMIT
    if path.exists():
        prior=json.loads(path.read_text('utf8'))
        start=clock.parse(prior['started'])
        end=clock.cutoff(start+clock.LIMIT,prior['deadline'],limit)
        # The monotonic clock is shared by processes on these Windows hosts.
        # A reset cannot prove how long we were down. Do not mint a fresh budget.
        if 'tick_end' in prior:
            previous=float(prior['tick_end'])
            last=float(prior['tick'])
            if not (math.isfinite(previous) and math.isfinite(last) and tick>=last):
                previous=tick
            tick_end=min(tick_end,previous)
        if wall<start and 'tick_end' not in prior:
            tick_end=tick
        if prior.get('expired'):
            tick_end=tick
    else:
        # A missing budget with existing execution journals is not a new episode.
        if any(folder.glob('*.json')):
            raise RuntimeError('missing deadline for previous child')
        start=wall
        end=clock.cutoff(start+clock.LIMIT,limit)
    tick_end=min(tick_end,tick+(end-wall))
    # Preserve the exact ISO stamp across commands despite normal wall/tick
    # read jitter. The monotonic cutoff is enforced without any grace period.
    if end-wall>(tick_end-tick)+1:
        end=wall+(tick_end-tick)
    record=dict(started=clock.iso(start),deadline=clock.iso(end),ref=ref,
                tick=tick,tick_end=tick_end)
    if end<=wall or tick_end<=tick:
        record['expired']=True
    clock.atomic(path,record)
    _remaining(end,tick_end)
    _prior_children(folder)
    return record


def run(folder, ref, record, command, artifact=None):
    if not command:
        raise ValueError('missing command')
    key(ref)
    if record.get('ref')!=ref or json.loads((folder/'deadline.json').read_text('utf8'))!=record:
        raise RuntimeError('stale child deadline')
    _prior_children(folder)
    tick=time.monotonic()
    end=clock.cutoff(record['deadline'])
    tick_end=min(record['tick_end'],tick+(end-time.time()))
    _remaining(end,tick_end)
    dest=folder/(ref+'.json')
    env=dict(os.environ,BACKFILL_NOT_AFTER=clock.iso(end),BACKFILL_REF=ref)
    state=dict(record,state='launching',launch=clock.iso(time.time()),parent=os.getpid())
    with clock.Monitor(end,path=artifact,kind='guarded') as monitor:
        _remaining(end,tick_end)
        clock.atomic(dest,state)
        try:
            _remaining(end,tick_end)
            child=subprocess.Popen(command,env=env)
        except (OSError,subprocess.TimeoutExpired):
            # No process handle was returned by CreateProcess. Record non-launch.
            state.update(state='exited',started=False,checked=clock.iso(time.time()))
            clock.atomic(dest,state)
            raise
        try:
            state.update(pid=child.pid,state='running')
            monitor.ref, monitor.child_pid=ref,child.pid
            clock.atomic(dest,state)
            while child.poll() is None:
                left=_remaining(end,tick_end)
                try:
                    child.wait(timeout=min(10,left))
                except subprocess.TimeoutExpired:
                    pass
            _remaining(end,tick_end)
        except subprocess.TimeoutExpired:
            state['expired']=True
        finally:
            # Even on a failed journal write, use only our Popen handle. Never
            # chase PIDs, kill a browser/process tree or release a production lock.
            try:
                if child.poll() is None:
                    child.terminate()
                    child.wait(timeout=30)
            finally:
                # The direct process can exit while a remote export is outstanding.
                # This journal alone is never a clearance certificate.
                state.update(state='exited' if child.poll() is not None else 'unknown',
                             returncode=child.returncode,checked=clock.iso(time.time()))
                clock.atomic(dest,state)
    return 124 if state.get('expired') else child.returncode


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument('--episode',type=key,required=True)
    parser.add_argument('--ref',type=key,required=True)
    parser.add_argument('--until')
    parser.add_argument('--artifact')
    parser.add_argument('command',nargs=argparse.REMAINDER)
    a=parser.parse_args()
    folder=HOME/a.episode
    with exclusive(folder):
        record=claim(folder,a.ref,a.until)
        if not a.command:
            print(json.dumps(record))
            return 0
        command=a.command[1:] if a.command[0]=='--' else a.command
        return run(folder,a.ref,record,command,a.artifact)


if __name__=='__main__':
    try:
        sys.exit(main())
    except subprocess.TimeoutExpired:
        sys.exit(124)
