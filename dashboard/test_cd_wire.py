import unittest
from datetime import datetime,timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
import sqlite3
import json
import time

import cd_direct as direct
import cd_wire as wire


def fixture(peer='rpa_D', kind='day', now=None):
    now=time.time() if now is None else now
    stamp=datetime.fromtimestamp(now-4,wire.ZONE)
    day=stamp.date()-timedelta(days=2)
    value={'day':day.isoformat(),'month':day.strftime('%Y-%m'),'week':day.strftime('%G-W%V')}[kind]
    scope=dict(job_code='voyage:shop',table='sample',business_day=value,account_id=None,account_name=None,ledger_id=13)
    return dict(ref='b'*32,source=peer,scope=scope,period_type=kind,phase='execute',phase_contract=3,
                baseline_reported=stamp.isoformat(),automatic_report_day=stamp.date().isoformat(),
                previous={},reason='failed',**{wire.SOURCES[peer]:dict(ordinary=1,repairs=1)})


class Adapter:
    def __init__(self):
        self.seen=[]

    def execute(self,req):
        self.seen.append(req)
        return dict(ref=req['ref'],status='wait',started=False,reason='busy')

    def inspect_target(self,req):
        assert req['phase']=='inspect'
        return dict(mode='agent',reason='missing snapshot')

    def inventory(self):
        return dict(routes=[])


class Protocol(unittest.TestCase):
    def setUp(self):
        self.db=sqlite3.connect(':memory:')
        self.addCleanup(self.db.close)
        self.db.execute('CREATE TABLE gap (id INTEGER,ledger INTEGER,payload TEXT,state TEXT)')
        tmp=TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.rt=Path(tmp.name)
        (self.rt/'cd-direct.json').write_text(json.dumps({k:wire.VERSION for k in wire.SOURCES}))
        self.adapter=Adapter()

    def packet(self,req):
        direct.bind(self.db,req,self.rt)
        self.assertEqual(req.get('cd_direct'),wire.VERSION)
        return direct.message(req)

    def call(self,text,peer):
        return direct.receive(text,peer,self.rt,lambda x:self.fail('legacy'),self.adapter)

    def test_all_periods_and_journal(self):
        for kind in ('week','month','day'):
            req=fixture(kind=kind)
            req['ref']=str(len(self.adapter.seen)+1)*32
            text=self.packet(req)
            answer=self.call(text,req['source'])
            self.assertTrue(direct.confirms(req,answer))
            self.assertEqual(answer,self.call(text,req['source']))
            self.assertFalse(direct.confirms(dict(req,cd_direct=direct.VERSION),answer))
        self.assertEqual(len(self.adapter.seen),3)

    def test_guarded_export_and_prior_turn(self):
        req=fixture('rpa_C')
        req['previous']={'result':{'status':'wait','started':False,'scheduled_export_pending':True}}
        answer=self.call(self.packet(req),'rpa_C')
        self.assertTrue(direct.confirms(req,answer))
        self.assertEqual(answer['status'],'needs_agent')
        self.assertFalse(self.adapter.seen)

    def test_invalid_scheduling_and_unsupported_instructions(self):
        for patch in (dict(phase='repair'),dict(delivery={'old':True}),dict(h_owner=dict(ordinary=0)),
                      dict(temu_owner={'requires_approval':True}),
                      dict(cd_handoff='return'),dict(task_deadline=time.time()-1),dict(phase='audit'),
                      dict(baseline_reported=datetime.fromtimestamp(time.time()+30,wire.ZONE).isoformat()),
                      dict(automatic_report_day='1970-01-01')):
            req=dict(fixture(),**patch)
            direct.bind(self.db,req,self.rt)
            self.assertNotIn('cd_direct',req)
        req=fixture()
        text=self.packet(req)
        self.assertEqual(self.call(text,'rpa_C')['status'],'uncertain')
        self.assertEqual(self.call(text[:-1]+',"command":"invalid"}','rpa_D')['status'],'uncertain')
        self.assertFalse(self.adapter.seen)

    def test_probe_cannot_invoke_production(self):
        req=fixture()
        probe=dict(samples=[req],probe='a'*32,peer='rpa_D',inventory=True)
        result=self.call(direct.PREFIX+'catalog '+json.dumps(probe),'rpa_D')
        self.assertFalse(result['started'])
        self.assertEqual(result['checks'][0]['ledger_id'],13)
        self.assertFalse(self.adapter.seen)

    def test_members_are_from_the_admitted_ledger_and_commands_removed(self):
        for idx,key in enumerate(wire.BATCHES):
            req=fixture()
            req['ref']=str(idx+1)*32
            day=datetime.fromisoformat(req['scope']['business_day']).date()
            items={}
            self.db.execute("DELETE FROM gap")
            for i in range(2):
                dt=day if key=='paired_batch' else day+timedelta(days=i)
                tbl='another' if i and key=='paired_batch' else 'sample'
                row=dict(id=13+i,table_name=tbl,period=dt.isoformat(),job_code=req['scope']['job_code'],
                         period_type='day',source_type='rpa_D',account_name=None,account_id=None,
                         reported_at=req['baseline_reported'],state='UNKNOWN')
                self.db.execute("INSERT INTO gap VALUES (?,?,?,?)",(i+1,13+i,json.dumps(row),'waiting'))
                if key in ('paired_batch','range_batch'):
                    items[tbl if key=='paired_batch' else row['period']]=dict(id=i+1,ledger=13+i,reported=row['reported_at'])
                else:
                    items[str(i+1)]=13+i
            req[key]=dict(members=items,start=day.isoformat(),end=dt.isoformat(),script='unsafe',entry='untrusted',route=row['job_code'])
            text=self.packet(req)
            self.assertNotIn('unsafe',text)
            self.assertNotIn('untrusted',text)
            answer=self.call(text,'rpa_D')
            self.assertTrue(direct.confirms(req,answer),answer)
            self.assertEqual(len(self.adapter.seen[-1]['cd_targets']),2)
            self.db.execute("UPDATE gap SET state='closed' WHERE id=2")
            fresh={k:v for k,v in req.items() if not k.startswith('cd_')}
            direct.bind(self.db,fresh,self.rt)
            self.assertNotIn('cd_direct',fresh)
