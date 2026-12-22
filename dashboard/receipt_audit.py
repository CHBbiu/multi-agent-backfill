"""Check actual receipt records without replaying a submission or changing the queue."""
import json
import logging
import os
import sqlite3
from contextlib import closing
from pathlib import Path
from receipt_backfills import SKIPPED_NO_RULE

ROOT = Path(__file__).resolve().parent / 'runtime' / 'unknown-watch'


def audit(cur, events):
    # A local opt-out never creates a finance request to look up.
    events = [event for event in events if event[2] != SKIPPED_NO_RULE]
    def rows(sql, params=()):
        cur.execute(sql,params)
        return cur.fetchall()

    now=rows('SELECT NOW()')[0][0]
    output=[]
    # Fetch each date/rule just once, even when several shops submitted the same rule.
    requests={}
    pairs=set()
    for offset in range(0,len(events),200):
        ids=[e[0] for e in events[offset:offset+200]]
        for event,day,status,task,rules,start in rows(
                "SELECT event_id,business_date,status,task_id,rule_versions_json,created_at "
                "FROM fca_receipt_backfill_events WHERE event_id IN ("+",".join(["%s"]*len(ids))+")",ids):
            requests.setdefault(event,[]).append((day,status,task,rules,start))
            if task and status=='submitted':
                pairs.update((rule,day) for rule in json.loads(rules or '{}'))
    bills_by_rule={}
    checks={}
    pairs=sorted(pairs)
    for offset in range(0,len(pairs),100):
        group=pairs[offset:offset+100]
        marks=",".join(["(%s,%s)"]*len(group))
        params=[v for pair in group for v in pair]
        for rule,day,*bill in rows(
                "SELECT source_rule_id,business_date,serial_number,shop,report_item,amount,status,updated_at "
                "FROM daily_income_expense_records WHERE (source_rule_id,business_date) IN ("+marks+") "
                "ORDER BY serial_number",params):
            bills_by_rule.setdefault((rule,day),[]).append(bill)
        for rule,day,task,issues in rows(
                "SELECT rule_id,business_date,task_id,JSON_LENGTH(issues) FROM fca_receipt_generation_progress "
                "WHERE (rule_id,business_date) IN ("+marks+")",params):
            checks[(rule,day)]=(task,issues)
    for event,ref,outcome in events:
        items=requests.get(event,[])
        if not items:
            output.append(dict(ref=ref,event=event,state='财务库未查到此请求',queue=outcome))
        for day,status,task,rules,start in items:
            item=dict(ref=ref,event=event,day=day,task=task,state=status,rules=[])
            output.append(item)
            if not task or status!='submitted':
                continue
            for rule in json.loads(rules or '{}'):
                bills=[b for b in bills_by_rule.get((rule,day),[]) if b[-1] and b[-1]>=start]
                current,issues=checks.get((rule,day),(None,None))
                same=current==task
                item['rules'].append(dict(rule=rule,task_matches=same,
                    issues=issues if same else None,
                    records=[dict(serial=b[0],shop=b[1],item=b[2],amount=b[3],status=b[4],updated=b[5]) for b in bills]))
            # A later refresh can overwrite progress. Date/rule/time alone do not prove authorship.
            if item['rules'] and all(r['records'] and r['task_matches'] and r['issues']==0 for r in item['rules']):
                item['state']='任务匹配且各规则均查到更新单据'
            elif any(r['records'] for r in item['rules']):
                item['state']='有相关单据更新，原任务结果待核实'
            else:
                item['state']='已提交，未查到更新单据'
    return dict(checked=now,events=output)


def main():
    import pymysql
    import yaml
    path=Path.home()/'Desktop/财分中枢系统/finance-center-platform/backend/config/finance.production.yaml'
    cfg=yaml.safe_load(path.read_text(encoding='utf-8-sig'))['databases']['receipt']
    with closing(sqlite3.connect((ROOT/'state.sqlite3').as_uri()+'?mode=ro',uri=True,timeout=5)) as db:
        events=db.execute("""SELECT event_id,ref,outcome FROM receipt_event
            WHERE created>=strftime('%s','now','-48 hours') OR outcome IS NULL ORDER BY created""").fetchall()
    with closing(pymysql.connect(**{k:cfg[k] for k in ('host','port','user','password','database')},
            connect_timeout=5,read_timeout=12,charset='utf8mb4')) as conn, conn.cursor() as cur:
        cur.execute('START TRANSACTION READ ONLY')
        data=audit(cur,events)
    temp=ROOT/'receipt-audit.tmp'
    temp.write_text(json.dumps(data,ensure_ascii=False,default=str,indent=2),encoding='utf8')
    os.replace(temp,ROOT/'receipt-audit.json')
    logging.info('Checked %s submissions',sum(e[2] != SKIPPED_NO_RULE for e in events))


if __name__=='__main__':
    logging.basicConfig(filename=ROOT/'receipt-audit.log',level=logging.INFO,encoding='utf8',
                        format='%(asctime)s %(message)s')
    try:
        main()
    except Exception as exc:
        logging.error('Receipt check deferred: %s',type(exc).__name__)
        raise
