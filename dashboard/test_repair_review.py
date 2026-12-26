import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch,Mock

import repair_memory as m
import repair_review as r
import repair_followup as f

T=1798104000


def row(ref='a',table='pdd_data',source='rpa_C',**kw):
    return dict(dict(ref=ref,source=source,table=table,reason='分页异常',time=T,
                     cause='分页遇到短页不能正常终止',steps=['核对分页条数和游标'],applicability='分页导出',
                     verification='原单核对一致',status='success'),**kw)


class Review(unittest.TestCase):
    def setUp(self):
        d=tempfile.TemporaryDirectory()
        self.addCleanup(d.cleanup)
        p=patch.multiple(m,HOME=Path(d.name)/'home',PROJECT=Path(d.name)/'project')
        p.start()
        self.addCleanup(p.stop)

    def catalog(self):
        rows=[row(),row('b','pdd_other'),row('c','jd_data','rpa_J')]
        cases,report=r.build(rows,{},T)
        for c in cases:
            path=m.PROJECT/c['folder']/(c['case_id']+'.md')
            path.parent.mkdir(exist_ok=True,parents=True)
            path.write_text(r.note(c),encoding='utf8')
            c.update(published=True,file_hash=m.digest(r.note(c)))
        r.atomic(m.HOME/'catalog.json',cases)
        return cases

    def test_rank_and_file_integrity(self):
        cases=self.catalog()
        q=dict(table='pdd_data',reason='分页异常',tags=['分页'])
        q['tags']=m.tags('分页故障')
        self.assertEqual([x['level'] for x in m.lookup(q)],['同表同异常','同平台同类缺陷'])
        self.assertEqual(m.lookup(dict(q,table='temu_x'))[0]['level'],'跨平台技术参考')
        self.assertFalse(m.lookup(dict(q,table='temu_x',tags=[])))
        self.assertFalse(m.lookup(dict(q,reason='不同现象',tags=[])))
        cid=cases[0]['case_id']
        (m.PROJECT/'repairs'/(cid+'.md')).write_text('edited',encoding='utf8')
        self.assertNotIn(cid,[c['case_id'] for c in m.lookup(q)])
        for c in cases:
            c['status']='待优化'
        self.assertFalse(m.rank(q,cases))

    def test_cross_and_feedback(self):
        items=self.catalog()
        req=dict(source='api',ref='one',scope={'table':'wechat_money'},reason='失败',
                 previous={'result':{'defect_evidence':{'limitation':'分页'}}},phase='repair')
        m.attach_repair_memory(req)
        cid=req['shared_solutions'][0]['case_id']
        m.attach_repair_memory(req)
        result=dict(memory_final_state='waiting',status='completed',solution={'adopted_case_ids':[cid,cid,'fake']})
        m.record_outcome(req,result)
        self.assertEqual(m.read_event('outcome','one')['status'],'pending')
        m.record_outcome(req,dict(result,memory_final_state='closed'))
        m.record_outcome(req,result)
        self.assertEqual(m.read_event('outcome','one')['adopted_case_ids'],[cid])
        self.assertEqual(m.read_event('outcome','one')['status'],'success')
        self.assertEqual(len(r.event_log()),2)

    def test_lifecycle(self):
        c=r.make_case(row())
        cid=c['case_id']
        events={('lookup',str(i)):(T,dict(source='rpa_D',cases=[{'case_id':cid}])) for i in range(3)}
        events.update({('outcome',str(i)):(T,dict(status='success',adopted_case_ids=[cid])) for i in range(3)})
        def current():
            return r.build([row()],events,T+10)[0][0]
        self.assertEqual(current()['status'],'待验证')
        self.assertEqual(current()['cross'],3)
        for i,status in enumerate(('已验证','优质经验','待优化','已失效','待验证')):
            kind=['scheduled_ok','scheduled_ok','recurrence','retire','restore'][i]
            events['observe',str(i)]=(T+i,dict(case_id=cid,kind=kind))
            self.assertEqual(current()['status'],status)

    def test_manual_pending_never_promotes_automatic(self):
        events={('lookup','a'):(T,dict(source='api',table='a',reason='x',cases=[])),
                ('outcome','a'):(T,dict(row(),manual=False,changed=True))}
        self.assertEqual(r.reconcile([row(status='pending')],events)[0]['status'],'pending')
        self.assertFalse(r.reconcile([],events))
        self.assertFalse(r.make_case(row(steps=[])))

    def test_common_distinct_platforms_and_recurrence(self):
        cases,report=r.build([row(gap_id=1),row('b',gap_id=2,time=T+90000)],{},T+90001)
        self.assertEqual(len(cases),1)
        self.assertEqual(cases[0]['recurrences'],1)
        self.assertEqual(cases[0]['status'],'待优化')
        self.assertEqual(len([x for x in self.catalog() if x['level']=='通用']),1)

    def test_publish_recovers_after_timeout_and_protects_edits(self):
        c=r.make_case(row())
        client=Mock()
        name='repairs/'+c['case_id']+'.md'
        path=m.PROJECT/name
        path.parent.mkdir(parents=True)
        def tool(op,**kw):
            if op=='bm_write':
                path.write_text(kw['content'],encoding='utf8')
                raise TimeoutError()
            return dict(results=[{'file_path':name}])
        client.tool.side_effect=tool
        with self.assertRaises(TimeoutError):
            r.publish(client,c,None)
        r.publish(client,c,None)
        self.assertTrue(c['published'])
        self.assertEqual(client.tool.call_count,2)
        path.write_text('edited',encoding='utf8')
        with self.assertRaises(ValueError):
            r.publish(client,c,c)

    def test_late_response_and_failed_adoption(self):
        cid=r.make_case(row())['case_id']
        events={('lookup','b'):(T,dict(source='rpa_C',cases=[dict(case_id=cid)]))}
        r.reconcile([row('b',status='failed',adopted_case_ids=[cid])],events)
        cases,report=r.build([row()],events,T)
        self.assertEqual(cases[0]['status'],'待优化')
        self.assertEqual(report['summary']['success'],0)
        self.assertEqual(report['summary']['optimized'],1)

    def test_scheduled_proof(self):
        now=r.datetime.now()
        with patch.object(f,'checked',return_value=[dict(trigger_type='scheduled',state='success',finished_at=now)]) as check:
            self.assertFalse(f.scheduled(None,dict(reason='',reported_at=now),'job'))
            check.assert_not_called()
            self.assertTrue(f.scheduled(None,dict(reason='run_id=r123456',reported_at=now),'job'))
            check.return_value[0]['trigger_type']='manual'
            self.assertFalse(f.scheduled(None,dict(reason='run_id=r123456',reported_at=now),'job'))

    def test_sensitive(self):
        for value in ['token=abc','密码：abc','cookie=abc','C:\\abc\\folder','abc@example.org','https://abc']:
            self.assertNotIn('abc',m.clean(value))

    def test_display_name_changes_only_lookup_signature(self):
        reason='task_failed:dead:retryable:实际登录店铺与名单不符'
        for extra in ('：甲旗舰店',':乙专卖店'):
            self.assertEqual(m.signature(reason+extra),m.signature(reason))
        self.assertNotEqual(m.signature(reason+'：甲旗舰店；编号不符'),m.signature(reason))
        self.assertNotEqual(m.signature('账号密码错误：甲旗舰店'),m.signature(reason))
        self.assertIn('分页终止',m.tags('已完成状态跨页重复，去重不足'))
        self.assertIn('页面状态',m.tags('点击筛选菜单时超时'))
        request=dict(previous={'result':{'reason':'已通过筛选菜单，但已完成状态跨页重复'}})
        self.assertEqual(m.info(request)['tags'],['分页终止'])

