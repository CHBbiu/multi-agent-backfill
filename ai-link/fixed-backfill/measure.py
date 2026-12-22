"""Read C/D receipt timings without claiming or replaying any job."""
import argparse
from collections import Counter
from datetime import datetime, timedelta, timezone
import json
import math
from pathlib import Path
import sqlite3
from statistics import median

ROOT = Path(__file__).resolve().parents[2]
RUNTIME = ROOT / "dashboard/runtime/unknown-watch"
BJ = timezone(timedelta(hours=8))
VERSION = 'cd-fixed-2'


def observations(data):
    if isinstance(data, dict):
        if isinstance(data.get('cd_execution'), dict):
            yield data
        for value in data.values():
            yield from observations(value)
    elif isinstance(data, list):
        for value in data:
            yield from observations(value)


def native(item, source, ledger, start):
    mark = item['cd_execution']
    if (mark.get('version') != VERSION or mark.get('peer') != source
            or not item.get('ref') or ledger not in [x['ledger_id'] for x in mark['targets']]):
        return
    a, b = mark['received'], mark['finished']
    if not (math.isfinite(a) and math.isfinite(b) and start <= a <= b):
        return
    status = item.get('status', '')
    if status == 'needs_agent' and item.get('started') is False:
        kind = '转交核实'
    elif status == 'wait' and item.get('started') is False:
        kind = '等待'
    elif (item.get('terminal') is True and item.get('started') is True and item.get('run_id')
          and item.get('activity') == 'backfill'):
        if status in ('completed','empty') and item.get('round_finished') is True:
            kind = '本机完成'
        elif status == 'failed':
            kind = '本机失败'
        else:
            kind = '未确认'
    else:
        kind = '未确认'
    return dict(machine=source,table=mark['scope']['table'],ref=item['ref'],kind=kind,
                seconds=round(b-a,3),targets=len(mark['targets']),at=datetime.fromtimestamp(a,BJ).isoformat())


def measure(db, start):
    seen = {}
    for source, lid, raw in db.execute("""SELECT g.source, g.ledger, h.evidence FROM history h
      JOIN gap g ON g.id=h.gap_id WHERE h.ended>=? AND g.source IN ('rpa_C','rpa_D')
      AND instr(h.evidence,'cd_execution')>0 ORDER BY h.ended""",(start,)):
        for item in observations(json.loads(raw)):
            row=native(item, source, lid, start)
            if row:
                seen[(source,row['ref'])]=row
    return list(seen.values())


def main():
    cli=argparse.ArgumentParser(description='按北京时间汇总已归档的快速入口回执。耗时为来源处理时间，含预检及核验。')
    cli.add_argument('--since',required=True,help='北京时间 YYYY-MM-DD 或 YYYY-MM-DDTHH:MM:SS')
    args=cli.parse_args()
    t=datetime.fromisoformat(args.since)
    start=(t if t.tzinfo else t.replace(tzinfo=BJ)).timestamp()
    with sqlite3.connect((RUNTIME/'state.sqlite3').as_uri()+'?mode=ro',uri=True) as db:
        db.execute('PRAGMA query_only=ON')
        db.execute('PRAGMA temp_store=MEMORY')
        items=measure(db,start)
    for source in ('rpa_C','rpa_D'):
        batch=[x for x in items if x['machine']==source]
        good=[x['seconds'] for x in batch if x['kind']=='本机完成']
        print(source,dict(Counter(x['kind'] for x in batch)),
              f'本机完成耗时中位数 {median(good):.2f} 秒' if good else '没有已归档的本机完成样本')
        for x in batch:
            print(x['at'],x['table'],x['kind'],x['targets'],'条',x['seconds'],'秒')


if __name__=='__main__':
    main()
