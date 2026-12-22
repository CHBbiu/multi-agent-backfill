"""Independent notification cadence and failure-isolated original-flight polling.

No retries, reservation release or business verdicts live here. Those remain
with the durable queue and source-specific handlers.
"""
import json
import logging

import cg_slots
import h_dispatch_slots as h_slots
import h_owner
import h_result
import i_dispatch_slots as i_slots
import i_result


class ResultNotifications:
    """Give every owner queue a turn, even if another queue fails or stays busy."""

    def __init__(self):
        self._due = {}

    def advance(self, db, cfg, now, send):
        delivered = False
        for name, notify in (('cgi', i_result.notify), ('dhk', h_result.notify)):
            if now < self._due.get(name, 0):
                continue
            self._due[name] = now + 45
            try:
                delivered = bool(notify(db, cfg, now, send)) or delivered
            except Exception:
                logging.exception('Owner notification %s deferred', name)
        return delivered


def poll_flights(db, conn, active, run, *, automatic=True, finance=False, accepted_only=False):
    """Advance each original request independently; offline mode never submits one."""
    machines = set()
    if accepted_only:
        machines.update(i_slots.SLOTS)
        for source in (*h_owner.SOURCES, *cg_slots.SOURCES):
            machines.update(h_slots.machine_slots(source))
    for flight in active:
        try:
            if accepted_only:
                if flight['machine'] not in machines and flight['machine']!='tracking:'+flight['id']:
                    continue
                packet = json.loads(flight['receipt'])
                req = packet.get('req') or {}
                if (not (h_result.active(req) or i_result.active(req)) or not packet.get('guard')
                        or not packet.get('submission_started') or not packet.get('session')
                        or db.execute('SELECT 1 FROM history WHERE id=?', (flight['id'],)).fetchone()):
                    continue
            run(db, conn, flight, automatic=automatic, finance=finance)
        except Exception:
            logging.exception('Pending flight %s', flight['id'])


class IndependentChecks:
    """The main thread owns scheduling. One outstanding poll per source, no backlog."""
    def __init__(self):
        from concurrent.futures import ThreadPoolExecutor
        self.pool = ThreadPoolExecutor(max_workers=20, thread_name_prefix='backfill')
        self.tracked = ThreadPoolExecutor(max_workers=8, thread_name_prefix='original')
        self.notices = ThreadPoolExecutor(max_workers=1, thread_name_prefix='notice')
        self.housekeeping = ThreadPoolExecutor(max_workers=3, thread_name_prefix='monitor')
        self.last_tracked = None
        self.active = {}
        self.warn_at = {}
        self.polling = {}

    def submit(self, key, action, *args):
        import time
        previous = self.active.get(key)
        if previous and not previous.done():
            if time.monotonic() >= self.warn_at[key]:
                logging.warning('Slow independent check %s; keeping original reservation', key)
                self.warn_at[key] = time.monotonic()+300
            return False
        pool=self.pool
        if key.startswith('tracking:'):
            for old in list(self.active):
                if old.startswith('tracking:') and self.active[old].done():
                    del self.active[old]
                    self.warn_at.pop(old,None)
            if sum(k.startswith('tracking:') for k in self.active)>=8:
                return False
            pool=self.tracked
            self.last_tracked=key
        elif key=='notices':
            pool=self.notices
        elif key in ('original-deliveries','cases','uu-fallback'):
            pool=self.housekeeping
        self.active[key] = pool.submit(action,*args)
        self.warn_at[key] = time.monotonic()+90
        self.active[key].add_done_callback(self._report)
        return True

    @staticmethod
    def _report(future):
        try:
            future.result()
        except Exception:
            logging.exception('Independent check deferred')

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        for pool in (self.pool,self.tracked,self.notices,self.housekeeping):
            pool.shutdown(wait=True)


def schedule_sources(checks, active, action, finance):
    """Serialize admissions. Poll each accepted execution slot independently."""
    checks.polling = {ref:f for ref,f in checks.polling.items() if not f.done()}
    groups = {}
    for flight in active:
        if flight['id'] in checks.polling:
            continue  # A deadline may move an outstanding read to tracking.
        source = flight['machine'].split('#',1)[0]
        key=source
        if (source=='api' or source.startswith('rpa_')) and 'phase' in flight.keys() and flight['phase']=='execute':
            try:
                packet=json.loads(flight['receipt'])
            except (KeyError,IndexError,ValueError,TypeError):
                packet=None
            handles=('local_started',) if source=='api' else ('request_id','session')
            if isinstance(packet,dict) and all(packet.get(k) for k in ('guard','submission_started',*handles)):
                key='accepted-'+flight['machine']
        groups.setdefault(key,[]).append(flight['id'])
    # A new read cannot bypass an older one indefinitely when the pool is full.
    old=[k for k in groups if k.startswith('tracking:')]
    if checks.last_tracked in old:
        offset=old.index(checks.last_tracked)+1
        old=old[offset:]+old[:offset]
    for key in [k for k in groups if not k.startswith('tracking:')]+old:
        ids=groups[key]
        if checks.submit(key,action,tuple(ids),finance):
            for ref in ids:
                checks.polling[ref]=checks.active[key]

