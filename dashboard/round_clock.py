"""Single deadline for a backfill tree. No dependencies on the collection project."""
from datetime import datetime, timezone
import json
import math
import os
from pathlib import Path
import subprocess
import threading
import time
import uuid

LIMIT = 5400
ENV = 'BACKFILL_NOT_AFTER'
ROOT = Path.home() / '.rpa-clock'
POLL = 60
STALL = 300


def iso(end):
    return datetime.fromtimestamp(end, timezone.utc).isoformat()


def parse(text):
    value = datetime.fromisoformat(text)
    if value.utcoffset() is None:
        raise ValueError('Missing time zone on backfill deadline')
    return value.timestamp()


def cutoff(*limits):
    ends = [time.time() + LIMIT]
    for value in (*limits, os.environ.get(ENV)):
        if value is not None:
            end = parse(value) if isinstance(value, str) else float(value)
            if not math.isfinite(end):
                raise ValueError('Invalid backfill deadline')
            ends.append(end)
    return min(ends)


def begin(job):
    """Bind at claim, never at enqueue. Preserve the earliest bound on repeat calls."""
    spec = job.get('native_spec') or {}
    if isinstance(spec, str):
        spec = json.loads(spec)
    previous=job.get('started_at')
    if isinstance(previous,datetime):
        if previous.tzinfo is None:
            previous=previous.replace(tzinfo=timezone.utc)
        previous=previous.timestamp()+LIMIT
    else:
        previous=None
    return cutoff(previous,job.get('_backfill_end'), job.get('task_deadline'),
                  spec.get('task_deadline'), spec.get('backfill_not_after'))


def available(end, reserve=0):
    seconds = end - time.time() - reserve
    if seconds <= 0:
        raise subprocess.TimeoutExpired('backfill', 0)
    return seconds


def window(start, end, need, deadline, earliest):
    return max(start, earliest) + need <= min(end, deadline if deadline is not None else end)


def atomic(path, obj):
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix('.' + uuid.uuid4().hex + '.tmp')
    tmp.write_text(json.dumps(obj, ensure_ascii=False), encoding='utf8')
    os.replace(tmp, path)


class Monitor:
    """Sample real completion counters or artifact growth. Silence alone cannot kill a job."""
    def __init__(self, end, *, path=None, directory=None, poll=POLL, stall=STALL, kind='child'):
        self.end, self.kind = end, kind
        self.path = Path(path) if path else None
        self.dest = (directory or ROOT / 'progress') / (uuid.uuid4().hex + '.json')
        self.poll, self.stall = poll, stall
        self.last = time.monotonic()
        self.value = self.size = 0
        self.stage = 'start'
        self.done = threading.Event()
        self.lock = threading.Lock()
        self.thread = threading.Thread(target=self.watch, daemon=True)
        self.write_error = False
        self.start_wall = time.time()

    def progress(self, stage, count):
        with self.lock:
            if count > self.value:
                self.stage, self.value, self.last = stage, count, time.monotonic()

    def sample(self, final=False):
        now = time.monotonic()
        if self.path:
            try:
                stat = self.path.stat()
                size = stat.st_size
                if self.path.suffix == '.json':
                    # Checkpoint files are often rewritten at a constant size.
                    info = json.loads(self.path.read_text(encoding='utf-8-sig'))
                    signal = tuple(info.get(k) for k in ('stage','status','page','rows','count','details'))
                    if signal != getattr(self,'checkpoint',None) and any(signal):
                        self.checkpoint=signal
                        self.progress('checkpoint',self.value+1)
                    size=0
                if size > self.size:
                    self.size = size
                    self.progress('artifact_bytes', size)
            except (OSError,ValueError,AttributeError):
                pass
        with self.lock:
            idle = max(0, int(now - self.last))
            status = ('ended' if final else 'deadline' if time.time() >= self.end
                      else 'diagnose' if idle >= self.stall else 'watch')
            data = dict(status=status, stage=self.stage, progress=self.value, kind=self.kind,
                        idle_seconds=idle, deadline=iso(self.end), checked=iso(time.time()), pid=os.getpid())
            if getattr(self,'ref',None):
                data.update(ref=self.ref,child_pid=self.child_pid)
        if status == 'diagnose':
            data['reason'] = ('artifact_missing' if self.path and not self.path.exists() else
                              'no_progress_signal' if not self.value else 'counter_unchanged')
        try:
            atomic(self.dest, data)
            if status == 'diagnose':
                atomic(self.dest.with_suffix('.diagnosis.json'), data)
        except OSError:
            self.write_error = True
        return data

    def watch(self):
        while not self.done.wait(self.poll):
            self.sample()

    def __enter__(self):
        self.sample()
        self.thread.start()
        return self

    def __exit__(self, *_):
        self.done.set()
        self.thread.join(timeout=2)
        self.sample(True)


def run(command, *, timeout, artifact=None, **kwargs):
    """Keep standard scheduled invocations byte-for-byte compatible."""
    if ENV not in os.environ:
        return subprocess.run(command, timeout=timeout, **kwargs)
    end = cutoff()
    env = dict(kwargs.pop('env', None) or os.environ)
    end = cutoff(end, env.get(ENV))
    env[ENV] = iso(end)
    with Monitor(end, path=artifact):
        return subprocess.run(command, env=env, timeout=available(end, 30), **kwargs)
