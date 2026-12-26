"""Offline child supervision tests. No production sessions, jobs or locks."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import Mock, patch

import round_guard as guard


class Clocks:
    def __init__(self):
        self.wall=1_800_000_000.0
        self.tick=12345.0

    def time(self):
        return self.wall

    def monotonic(self):
        return self.tick


class GuardSafety(unittest.TestCase):
    def setUp(self):
        root=tempfile.TemporaryDirectory()
        self.addCleanup(root.cleanup)
        self.folder=Path(root.name)
        self.times=Clocks()
        for context in (patch.object(guard,'time',self.times),
                        patch.object(guard.clock,'time',self.times),
                        patch.object(guard.clock,'ROOT',self.folder/'monitor'),
                        patch.dict(os.environ,{},clear=False)):
            context.start()
            self.addCleanup(context.stop)
        os.environ.pop(guard.clock.ENV,None)

    def read(self,ref):
        return json.loads((self.folder/(ref+'.json')).read_text('utf8'))

    def test_reserved_names_do_not_overwrite_journal(self):
        original=guard.claim(self.folder,'one')
        for name in ('deadline','DeadLine','WRITER','aux','COM2','lpt1','nul','a/b','..'):
            with self.subTest(name=name),self.assertRaises(ValueError):
                guard.claim(self.folder,name)
        self.assertEqual(self.read('deadline'),original)

    def test_same_and_different_refs_block_after_guard_loss(self):
        guard.claim(self.folder,'original')
        for state in ('launching','running','unknown'):
            guard.clock.atomic(self.folder/'original.json',dict(state=state,ref='original',pid=777))
            for ref in ('original','retry'):
                with self.subTest(state=state,ref=ref),self.assertRaises(RuntimeError):
                    guard.claim(self.folder,ref)
        guard.clock.atomic(self.folder/'original.json',dict(state='exited',ref='original'))
        self.assertEqual(guard.claim(self.folder,'retry')['ref'],'retry')

    def test_old_format_preserves_tighter_limit_and_rejects_missing_budget(self):
        f=self.folder/'deadline.json'
        old=dict(started=guard.clock.iso(self.times.wall-5370),
                 deadline=guard.clock.iso(self.times.wall+15),ref='old')
        guard.clock.atomic(f,old)
        guard.clock.atomic(self.folder/'old.json',dict(state='exited',ref='old',returncode=0))
        saved=guard.claim(self.folder,'retry',self.times.wall+200)
        self.assertEqual(saved['deadline'],old['deadline'])
        f.unlink()
        with self.assertRaises(RuntimeError):
            guard.claim(self.folder,'new')

    def test_regressed_wall_between_commands_does_not_reset_budget(self):
        old=guard.claim(self.folder,'first')
        self.times.tick+=5390
        self.times.wall-=600
        saved=guard.claim(self.folder,'second')
        self.assertEqual(saved['tick_end'],old['tick_end'])
        self.assertEqual(guard.clock.parse(saved['deadline'])-self.times.wall,10)
        self.times.tick+=10
        with self.assertRaises(subprocess.TimeoutExpired):
            guard.claim(self.folder,'third')

    def test_tick_reset_or_wall_expiry_stays_terminal(self):
        guard.claim(self.folder,'first')
        self.times.tick-=1
        with self.assertRaises(subprocess.TimeoutExpired):
            guard.claim(self.folder,'second')
        self.times.tick+=5
        self.times.wall-=100
        with self.assertRaises(subprocess.TimeoutExpired):
            guard.claim(self.folder,'third')

    def test_old_record_must_not_override_shorter_deadline(self):
        stale=guard.claim(self.folder,'one')
        guard.claim(self.folder,'one',self.times.wall+30)
        with patch.object(guard.subprocess,'Popen') as spawn,self.assertRaises(RuntimeError):
            guard.run(self.folder,'one',stale,['test'])
        spawn.assert_not_called()

    def test_backwards_time_in_child_terminates_only_its_handle(self):
        record=guard.claim(self.folder,'first',self.times.wall+5)
        process=Mock(pid=800,returncode=None)
        process.poll.side_effect=lambda:process.returncode
        def wait(timeout):
            if process.terminate.called:
                process.returncode=1
                return 1
            self.assertLessEqual(timeout,5)
            self.times.tick+=timeout
            self.times.wall-=100
            raise subprocess.TimeoutExpired('test',timeout)
        process.wait.side_effect=wait
        with patch.object(guard.subprocess,'Popen',return_value=process) as spawn:
            self.assertEqual(guard.run(self.folder,'first',record,['test']),124)
        spawn.assert_called_once()
        process.terminate.assert_called_once_with()
        self.assertTrue(self.read('first')['expired'])
        self.assertEqual(self.read('first')['state'],'exited')
        with self.assertRaises(subprocess.TimeoutExpired):
            guard.claim(self.folder,'retry')

    def test_write_error_ends_only_direct_child_and_records_exit(self):
        record=guard.claim(self.folder,'first')
        process=Mock(pid=812,returncode=None)
        process.poll.side_effect=lambda:process.returncode
        process.wait.side_effect=lambda timeout:setattr(process,'returncode',1)
        atomic=guard.clock.atomic
        def fail(path,data):
            if data.get('state')=='running':
                raise OSError('simulated write failure')
            atomic(path,data)
        with patch.object(guard.subprocess,'Popen',return_value=process), \
                patch.object(guard.clock,'atomic',side_effect=fail),self.assertRaises(OSError):
            guard.run(self.folder,'first',record,['test'])
        process.terminate.assert_called_once_with()
        process.wait.assert_called_once_with(timeout=30)
        self.assertEqual(self.read('first')['state'],'exited')

    def test_termination_unconfirmed_blocks_other_ref(self):
        record=guard.claim(self.folder,'first')
        process=Mock(pid=811,returncode=None)
        process.poll.return_value=None
        process.wait.side_effect=OSError('simulated process handle error')
        with patch.object(guard.subprocess,'Popen',return_value=process),self.assertRaises(OSError):
            guard.run(self.folder,'first',record,['test'])
        self.assertEqual(self.read('first')['state'],'unknown')
        with self.assertRaises(RuntimeError):
            guard.claim(self.folder,'other')

    def test_local_non_business_child_inherits_earliest_deadline_and_can_repeat(self):
        # A harmless local child, with every file and environment override isolated.
        future=guard.clock.iso(time.time()+120)
        os.environ[guard.clock.ENV]=future
        command=[sys.executable,'-B','-c',
                 "import os; assert os.environ['BACKFILL_NOT_AFTER']=="+repr(future)]
        with patch.object(guard,'time',time),patch.object(guard.clock,'time',time):
            for ref in ('a','a','b'):
                claim=guard.claim(self.folder,ref)
                self.assertEqual(guard.run(self.folder,ref,claim,command),0)
                self.assertEqual(self.read(ref)['state'],'exited')
            self.assertEqual(os.environ[guard.clock.ENV],future)
            with self.assertRaises(subprocess.TimeoutExpired):
                guard.claim(self.folder,'c',time.time()-10)
            with self.assertRaises(subprocess.TimeoutExpired):
                guard.claim(self.folder,'d')

    @unittest.skipUnless(os.name=='nt','Windows execution guard')
    def test_windows_entrypoint_sequential_children_and_expired_retry(self):
        env=dict(os.environ,USERPROFILE=str(self.folder),HOME=str(self.folder))
        env.pop(guard.clock.ENV,None)
        prefix=[sys.executable,'-B','-X','utf8',str(Path(guard.__file__).resolve()),
                '--episode','gap-13','--ref','r1']
        stamp=guard.clock.iso(time.time()+150)
        def run(args):
            return subprocess.run(prefix+args,env=env,capture_output=True,timeout=25)
        first=run(['--until',stamp])
        self.assertEqual(first.returncode,0,first.stderr)
        self.assertEqual(json.loads(first.stdout)['deadline'],stamp)
        child=['--',sys.executable,'-B','-c',
               'import os; assert os.environ["BACKFILL_NOT_AFTER"]=='+repr(stamp)]
        for _ in range(2):
            res=run(child)
            self.assertEqual(res.returncode,0,res.stderr)
        folder=self.folder/'.rpa-clock'/'episodes'/'gap-13'
        self.assertEqual(json.loads((folder/'r1.json').read_text('utf8'))['state'],'exited')
        self.assertEqual(run(['--until',guard.clock.iso(time.time()-1)]).returncode,124)
        prefix[-1]='r2'
        self.assertEqual(run(child).returncode,124)
        self.assertFalse((folder/'r2.json').exists())


if __name__=='__main__':
    unittest.main()
