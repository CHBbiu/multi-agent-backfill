import unittest
from pathlib import Path
from types import SimpleNamespace
from install import patch

class InstalledBoundary(unittest.TestCase):
    def test_incompatible_messages_cannot_queue_behind_native(self):
        root=Path(__file__).resolve().parents[2]
        for peer,path in [('rpa_C',root/'ai-link/source/apb/executor.py'),
                          ('rpa_D',root/'.scratch/unified-receipts-20261211/code/ai-link/apb/executor.py')]:
            t=path.read_text(encoding='utf8')
            if peer=='rpa_C':
                t=t.replace('            process = subprocess.Popen(argv','            argv, extra_env = c_route.primary(sid, item, argv, extra_env, text)\n            process = subprocess.Popen(argv')
            text=patch(t,peer)
            import textwrap
            entry=text[text.index('    def op_send_message('):text.index('    def op_stop_session(')]
            vars={'Rejected':ValueError,'time':__import__('time')}
            exec(textwrap.dedent(entry),vars)
            item=dict(queue=['CD-FIXED-1 / test'],turns=0,workspace='rpa',native_id=None,pid=None,status='queued')
            receiver=SimpleNamespace(session=lambda *_:item,save=lambda:None,pump=lambda:None)
            owner=SimpleNamespace(workspaces=['rpa'])
            with self.assertRaises(ValueError):
                vars['op_send_message'](receiver,owner,'session','followup')
            self.assertEqual(item['queue'],['CD-FIXED-1 / test'])
            item.update(queue=[],turns=1,cd_fixed=True)
            with self.assertRaises(ValueError):
                vars['op_send_message'](receiver,owner,'session','followup')
            item.update(queue=[],turns=0,cd_fixed=False)
            vars['op_send_message'](receiver,owner,'session','legacy')
            self.assertEqual(item['queue'],['legacy'])
