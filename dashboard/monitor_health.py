"""Local supervision. Never kill or duplicate a running dispatcher or collector."""
import json
import logging
import os
import sqlite3
import subprocess
import time
from contextlib import closing
from datetime import datetime
from unknown_watch import RUNTIME, indexed_alive, POLL_SECONDS


def run():
    now=time.time()
    with closing(sqlite3.connect((RUNTIME/'state.sqlite3').as_uri()+'?mode=ro',uri=True,timeout=4)) as db:
        scanned,live=db.execute('SELECT scanned, live_at FROM indexed_cursor').fetchone()
    state=dict(checked=datetime.now().isoformat(timespec='seconds'),scanned=scanned,
               fresh=indexed_alive(now,live))
    for role,name,limit in [('monitor','RPA-Unknown-Indexed-Monitor',POLL_SECONDS+90),
                            ('dispatch','RPA-Unknown-Backfill-Dispatcher',180)]:
        path=RUNTIME/(role+'.pulse')
        elapsed=int(now-path.stat().st_mtime) if path.exists() else None
        state[role]=elapsed
        if elapsed is not None and elapsed<=limit:
            continue
        # Only start an enabled, idle task after an abnormal exit. Respect manual stops.
        command = ("$t=Get-ScheduledTask -TaskName '"+name+"' -ErrorAction Stop; "
                   "$r=($t | Get-ScheduledTaskInfo).LastTaskResult; "
                   "if ($t.State -eq 'Ready' -and $r -notin @(0,267014,267011)) "
                   "{Start-ScheduledTask -TaskName $t.TaskName -ErrorAction Stop; 'started'} else {[string]$t.State}")
        reply=subprocess.run(['powershell.exe','-NoProfile','-NonInteractive','-Command',command],
            capture_output=True,creationflags=subprocess.CREATE_NO_WINDOW,timeout=18,check=True)
        state[role+'_status']=reply.stdout.decode('ascii','replace').strip()
        logging.warning('Late %s pulse age=%s state=%s',role,elapsed,state[role+'_status'])
    tmp=RUNTIME/'health.tmp'
    tmp.write_text(json.dumps(state,indent=2),encoding='utf8')
    os.replace(tmp,RUNTIME/'health.json')
    if not state['fresh']:
        logging.warning('Scan is stale, last cursor %s',scanned)


if __name__=='__main__':
    logging.basicConfig(filename=RUNTIME/'health.log',level=logging.INFO,
                        format='%(asctime)s %(message)s',encoding='utf8')
    try:
        run()
    except Exception:
        logging.exception('Health check could not complete')
        raise
