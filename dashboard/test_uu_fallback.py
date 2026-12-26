import unittest
import time
import uu_fallback as u


class Backup(unittest.TestCase):
    def setUp(self):
        self.now=time.time()
        self.req=dict(ref='f'*32,source='rpa_D',phase='execute',scope=dict(ledger_id=3))
        self.p=dict(req=self.req,receiver='rpa_D',request_id='req_1',startup_error_id='req_1',
                    result=dict(status='uncertain'),audit_needed=True,result_at=self.now-50,
                    fallback_needed='failed',failed_audits=[dict(request_id='req_2'),dict(request_id='req_3')])
        self.proof=dict(host='DESKTOP-EEOIIBE',ref=self.req['ref'],request_id='req_1',
                receiver='rpa_D',checked=self.now,ready=True,boot=self.now-12,pid=432,session=None)

    def test_only_new_healthy_receiver_can_rearm_one_readonly_check(self):
        self.assertTrue(u.can_review(self.p,self.proof,self.now))
        for changed in [dict(pid=None),dict(ref='z'),dict(ready=False),dict(host='wrong'),
                        dict(boot=self.now-120),dict(request_id='wrong'),dict(checked=self.now-1000)]:
            self.assertFalse(u.can_review(self.p,dict(self.proof,**changed),self.now))
        for changed in [dict(session='x'),dict(accepted=True),dict(uu_reviewed=True),dict(execution_watch={'since':1})]:
            self.assertFalse(u.can_review(dict(self.p,**changed),self.proof,self.now))

    def test_never_accept_mismatched_session_or_queued_result(self):
        p=dict(self.p,session='s',execution_watch=dict(session='s',ref=self.req['ref'],turn=2))
        evidence=dict(self.proof,session='s',turn=2,idle=True,queued=0,answer=dict(ref=self.req['ref']))
        self.assertTrue(u.matches_session(p,evidence,self.now))
        for changed in [dict(queued=1),dict(idle=False),dict(session='other'),dict(turn=3),
                        dict(answer=dict(ref='wrong')),dict(answer=dict(ref=self.req['ref'],pending_write=True))]:
            self.assertFalse(u.matches_session(p,dict(evidence,**changed),self.now))

    def test_long_replies_need_paced_frames_and_matching_identity(self):
        from unittest.mock import Mock
        terminal=Mock(return_value=self.proof.copy())
        u.read_one({},self.p,terminal)
        self.assertTrue(terminal.call_args.kwargs.get('paced_frames'))
        terminal.return_value=dict(self.proof,request_id='other')
        with self.assertRaises(ValueError):
            u.read_one({},self.p,terminal)

    def test_one_python_wrapper_and_its_executor_are_one_receiver(self):
        root=dict(pid=12892,parent=2688,boot=90)
        child=dict(pid=34996,parent=12892,boot=92)
        for group in ([root],[root,child],[child,root]):
            info=dict(receivers=group,paths_ready=True)
            u.receiver_status(info)
            self.assertEqual(info,dict(ready=True,pid=12892,boot=90))
        for group in ([],[root,dict(child,parent=750)], [root,dict(child,boot=80)],
                      [root,child,dict(child,pid=75)], [root,root], [dict(root,parent=34996),child]):
            info=dict(receivers=group,paths_ready=True)
            u.receiver_status(info)
            self.assertFalse(info['ready'])
        info=dict(receivers=[root,child],paths_ready=False)
        u.receiver_status(info)
        self.assertFalse(info['ready'])

    def test_k_display_name_requires_pinned_device_and_unique_match(self):
        host='SC-202609211911'
        k=dict(deviceName='rpa_K',deviceId='aeawv46jp4bhyvt6',isOnline=True)
        legacy=dict(k,deviceName=host)
        self.assertEqual(u.unique_device(host,[k]),k)
        self.assertIsNone(u.unique_device(host,[legacy]))
        for devices in ([k,k],[k,legacy],[dict(k,isOnline=False)],[dict(k,deviceId='other')]):
            self.assertIsNone(u.unique_device(host,devices))
        self.assertIsNone(u.unique_device('DESKTOP-EEOIIBE',[k]))

    def test_alias_identity_and_repeated_checks(self):
        from unittest.mock import patch
        import hashlib
        for source,(host,_) in u.HOSTS.items():
            with self.subTest(source=source), patch.dict(u.DEVICE_DIGESTS,
                    {source:hashlib.sha256(b'known').hexdigest()}):
                alias=dict(deviceName=source,deviceId='known',isOnline=True)
                legacy=dict(alias,deviceName=host)
                for _ in range(2):
                    self.assertEqual(u.unique_device(host,[alias]),alias)
                    self.assertIsNone(u.unique_device(host,[legacy]))
                    self.assertEqual(u.unique_device(host,[alias,dict(legacy,deviceId='unrelated')]),alias)
                for other in (source.lower(),source+' ', 'CHB', '主控点电脑2'):
                    self.assertIsNone(u.unique_device(host,[dict(alias,deviceName=other)]))
                for devices in ([alias,legacy],[alias,dict(alias,deviceId='other')],
                                [alias,dict(alias,deviceName='wrong')],[dict(alias,isOnline=False)],
                                [dict(alias,deviceId='other')],[dict(alias,deviceId='')]):
                    self.assertIsNone(u.unique_device(host,devices))
                with patch.dict(u.DEVICE_DIGESTS,{},clear=True):
                    self.assertIsNone(u.unique_device(host,[alias]))
        self.assertIsNone(u.unique_device('unregistered',[alias]))

    def test_k_alias_does_not_replace_hostname_check(self):
        from unittest.mock import Mock
        p=dict(self.p,req=dict(self.req,source='rpa_K'),receiver='rpa_K_code')
        proof=dict(self.proof,receiver='rpa_K_code',host='rpa_K')
        with self.assertRaises(ValueError):
            u.read_one(dict(deviceName='rpa_K'),p,Mock(return_value=proof))
        self.assertLess(u.PROBE.index('wrong host'),u.PROBE.index('executor.json'))

    def test_h_receiver_uses_its_own_verified_session_directory(self):
        base=dict(self.p,req=dict(self.req,source='rpa_H'))
        for receiver,folder in [('rpa_H','rpa_H'),('rpa_H_DSH',r'rpa_H\deepseek-harness')]:
            for _ in range(2):
                self.assertEqual(u.route(dict(base,receiver=receiver)),('DESKTOP-UG3H5KK',folder))
        self.assertIsNone(u.route(dict(base,receiver='rpa_H_unknown')))

    def test_unknown_route_does_not_guess(self):
        for src in ['api','rpa_X','rpa_E','rpa_A']:
            self.assertIsNone(u.route(dict(self.p,req=dict(self.req,source=src))))
        self.assertIsNone(u.route(dict(self.p,receiver='rpa_C')))
        for src in 'CDGHIJK':
            peer={'I':'rpa-I-project','J':'rpa_J_code','K':'rpa_K_code'}.get(src,'rpa_'+src)
            self.assertIsNotNone(u.route(dict(self.p,req=dict(self.req,source='rpa_'+src),receiver=peer)))

    def test_project_config_and_deferred_failed_probes(self):
        self.assertEqual(u.route(dict(self.p,req=dict(self.req,source='rpa_I'),
                                      receiver='rpa-I-project'))[1],'rpa-I/project-agent')
        import tempfile
        from unittest.mock import patch
        from pathlib import Path
        with tempfile.TemporaryDirectory() as tmp,patch.object(u,'OUT',Path(tmp)):
            self.assertFalse(u.deferred('DESKTOP-EEOIIBE',self.now))
            u.record_failure('DESKTOP-EEOIIBE',self.now)
            self.assertTrue(u.deferred('DESKTOP-EEOIIBE',self.now+59))
            self.assertFalse(u.deferred('DESKTOP-HILFQI0',self.now+59))
            self.assertFalse(u.deferred('DESKTOP-EEOIIBE',self.now+600))
            u.clear_failure('DESKTOP-EEOIIBE')
            self.assertFalse(u.deferred('DESKTOP-EEOIIBE',self.now+59))

    def test_ended_unresolved_original_not_polled_every_ten_seconds(self):
        import unknown_dispatch as d
        from unittest.mock import patch,Mock
        for machine in ('rpa_K','rpa_I','rpa_G','rpa_C','rpa_D'):
            req=dict(self.req,source=machine,task_deadline=self.now-120)
            p=dict(req=req,observed_end=self.now-350,session='ended',request_id='req',audit_needed=True)
            with patch.object(d,'remote_poll',return_value={'status':'uncertain'}) as read,patch.object(d.time,'time') as clock:
                for offset in [0,11,22,80,300]:
                    clock.return_value=self.now+offset
                    d.poll_remote_until(req,p,Mock(),req['task_deadline'])
                self.assertEqual(read.call_count,2)
                clock.return_value=self.now+700
                d.poll_remote_until(req,p,Mock(),req['task_deadline'])
                self.assertEqual(read.call_count,3)
