"""Read-only controller overview using a private SQLite database and temporary files."""
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import timeout_queue as tq
import unknown_watch


class TimeoutOverview(unittest.TestCase):
    def setUp(self):
        self.home=Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.runtime=self.home/'runtime'/'unknown-watch'
        self.runtime.mkdir(parents=True)
        self.enterContext(patch.object(tq,'RUNTIME',self.runtime))
        self.enterContext(patch.object(Path,'home',return_value=self.home))
        self.db=unknown_watch.open_state(':memory:')
        self.addCleanup(self.db.close)
        self.now=1798099200

    def page(self):
        path=self.runtime/'index.html'
        self.db.execute('PRAGMA query_only=ON')
        try:
            tq.overview(self.db,path,self.now)
        finally:
            self.db.execute('PRAGMA query_only=OFF')
        return path.read_text(encoding='utf8')

    def holds(self):
        self.db.execute("""CREATE TABLE hold_reconcile(ref TEXT PRIMARY KEY,gap_id INTEGER,stage TEXT,
                        detail TEXT,checked REAL,next_check REAL,proof TEXT)""")

    def dispatch(self):
        for i in (1,2):
            ref='original'+str(i)
            self.db.execute("""INSERT INTO gap(id,ledger,identity,source,tbl,period,payload,observed,due,state)
                VALUES(?,?,'scope','rpa_D','orders','2026-12-24','{}',0,0,'uncertain')""",(i,i))
            self.db.execute("INSERT INTO task_clock VALUES(?,?,?,'running',?)",
                            (i,self.now-5500,self.now-100,self.now-100))
            self.db.execute("INSERT INTO dispatch VALUES(?,?,?,?,?,?,?)",
                            (ref,i,'tracking:'+ref,'scope'+str(i),'execute',
                             json.dumps(dict(result=dict(process_active=i==1),private='RECEIPT-SECRET')),self.now-5500))

    def test_legacy_database_does_not_claim_counts_or_release(self):
        self.dispatch()
        page=self.page()
        self.assertNotIn('异常自检',page)
        self.assertNotIn('共享修复经验',page)
        self.assertNotIn('已撤位',page)

    def test_only_exact_reference_matches_and_tracking_is_not_clearance(self):
        self.holds()
        self.dispatch()
        self.db.executemany('INSERT INTO hold_reconcile VALUES(?,?,?,?,?,?,?)',[
            ('original1',1,'verify','<待查>',self.now,self.now+3600,'RAW-PROOF'),
            ('different',2,'released','已退位',self.now,None,'RAW-PROOF'),
            ('third',3,'mismatch','任务编号有误',self.now,self.now+30,'RAW-PROOF'),
            ('fourth',4,'releasing','退出已确认',self.now,self.now+60,'RAW-PROOF'),
            ('older',5,'released','旧记录',self.now-86401,None,'RAW-PROOF')])
        page=self.page()
        for text in ('已超时，原回执有生产活动迹象','已超时，原单是否退出待核实','已确认退出，等待撤位',
                     '原单记录不一致','任务编号有误','&lt;待查&gt;','尚无原单退出证明','<td>已撤位</td>',
                     tq.datetime.fromtimestamp(self.now+3600,tq.BEIJING).strftime('%m-%d %H:%M')):
            self.assertIn(text,page)
        for private in ('<待查>','RECEIPT-SECRET','RAW-PROOF','旧记录'):
            self.assertNotIn(private,page)

    def test_only_valid_summary_and_local_outbox_names_are_displayed(self):
        report=self.runtime.parent/'repair-memory'/'report.json'
        report.parent.mkdir()
        for bad in ('not-json','[]','{"summary":{"lookups":0}}'):
            report.write_text(bad,encoding='utf8')
            self.assertNotIn('经验报告',self.page())
        data=dict(day='2026-12-24',generated_at='2026-12-24 23:30:01',cases=['CASE-SECRET'],
                  summary=dict(lookups=3,adopted=2,success=1,pending_publish=0))
        report.write_text(json.dumps(data),encoding='utf8')
        pending=self.home/'.rpa-memory'/'outbox'
        pending.mkdir(parents=True)
        (pending/'unrelated.json').touch()
        self.assertNotIn('离线队列',self.page())
        (pending/('a'*32+'.json')).write_text('EVENT-SECRET',encoding='utf8')
        page=self.page()
        for text in ('2026-12-24 23:30','当天查询 3 单','采用 2 个案例','验证成功 1 个','待发布 0 个',
                     '主控本机离线队列有 1 个待补传文件'):
            self.assertIn(text,page)
        self.assertNotIn('CASE-SECRET',page)
        self.assertNotIn('EVENT-SECRET',page)
