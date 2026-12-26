import copy
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

import agent_check
import unknown_agent as agent


class IReceiverRouting(unittest.TestCase):
    def setUp(self):
        directory = self.enterContext(tempfile.TemporaryDirectory())
        self.config = Path(directory) / 'unknown-watch.json'
        self.config.write_text(json.dumps({'source_execution_receivers': {'rpa_I': 'rpa-I-project'}}), encoding='utf-8')
        routes = Path(directory) / 'config.toml'
        routes.write_text(''.join(
            f'[mcp_servers.{name}]\ncommand="apb-mcp"\n'
            f'[mcp_servers.{name}.env]\nAPB_RELAY_URL="https://routing-fixture.ts.net"\n'
            for name in ('ai-link-tail-rpa-i', 'ai-link-tail-rpa-c',
                         'ai-link-tail-rpa-h-deepseek', 'ai-link-tail-rpa-k')
        ), encoding='utf-8')
        self.enterContext(patch.object(agent, 'CONFIG', self.config))
        self.enterContext(patch.object(agent_check, 'OWNER_CONFIG', self.config))
        self.enterContext(patch.object(agent, 'PROJECT_CONFIG', routes))
        self.enterContext(patch.object(agent_check, 'PROJECT_CONFIG', routes))

    def request(self, **changes):
        return dict(dict(source='rpa_I', phase='check', period_type='day',
                         ref='a' * 32, previous={}, scope={}), **changes)

    def test_configured_i_receiver_owns_every_phase_without_project_flag(self):
        for phase in ('check', 'execute', 'prepare_repair', 'repair', 'audit', 'delivery_audit'):
            with self.subTest(phase=phase):
                req = self.request(phase=phase, original_ref='b' * 32,
                                   original_session='old-production-session',
                                   original_receiver='rpa-I-production')
                before = copy.deepcopy(req)
                peer, transport = agent.remote_target(req)
                self.assertEqual(peer, 'rpa-I-project')
                self.assertEqual(transport['env']['APB_RELAY_URL'], 'https://routing-fixture.ts.net')
                self.assertEqual(req, before)

    def test_dashboard_online_probe_uses_current_owner_and_retains_original_receiver(self):
        client = Mock()
        with patch.object(agent_check, 'StdioLink', return_value=client):
            with agent_check.linked('rpa_I') as (peer, _):
                self.assertEqual(peer, 'rpa-I-project')
            with agent_check.linked('rpa_I', receiver='rpa-I-production') as (peer, _):
                self.assertEqual(peer, 'rpa-I-production')

    def test_dashboard_persists_receiver_before_submission_and_uses_it_after_config_change(self):
        from contextlib import contextmanager
        client = Mock()
        client.tool.return_value = {'result': {'session_id': 'owner-session'}}
        @contextmanager
        def link(source, **kwargs):
            yield kwargs.get('receiver', 'rpa-I-project'), client
        checks = agent_check.AgentChecks(self.config.parent / 'checks.sqlite3')
        with (patch.object(agent_check, 'linked', side_effect=link) as connect,
              patch.object(agent_check, 'require_online_peer'),
              patch('solution_memory.lookup',side_effect=AssertionError('ordinary case lookup'))):
            job = checks.create('rpa_I', 'sample', '2026-12-10', ['sample'])
            self.assertEqual(job['receiver'], 'rpa-I-project')
            client.tool.return_value = {'result': {'status': 'running'}}
            checks.poll(job)
            self.assertEqual(connect.call_args.kwargs, {'receiver': 'rpa-I-project'})
            # Exercise an actual legacy row. A stale page with a missing
            # receiver must never redirect a stored project-agent session.
            from contextlib import closing
            import backfill_rollout
            with patch.object(backfill_rollout,'stage',return_value='all'):
                before=connect.call_count
                self.assertEqual(checks.poll(dict(job,receiver=None))['receiver'],'rpa-I-project')
                self.assertEqual(connect.call_count,before)
            with closing(checks._connect()) as conn,conn:
                conn.execute('UPDATE agent_check SET receiver=NULL WHERE id=?',(job['id'],))
            legacy = checks.get(job['id'])
            self.assertIsNone(legacy['receiver'])
            checks.poll(legacy)
            self.assertEqual(connect.call_args.kwargs, {'receiver': 'rpa-I-production'})

    def test_invalid_i_override_is_rejected_instead_of_falling_back(self):
        invalid = [None, [], 'rpa-I-project', {'rpa_I': None}, {'rpa_I': ''},
                   {'rpa_I': 'rpa-I-production'}, {'rpa_I': 'rpa_C'},
                   {'rpa_I': ['rpa-I-project']}]
        for receivers in invalid:
            with self.subTest(receivers=receivers):
                self.config.write_text(json.dumps({'source_execution_receivers': receivers}), encoding='utf-8')
                try:
                    agent.remote_target(self.request())
                except Exception as error:
                    self.assertIsInstance(error, ValueError)
                else:
                    self.fail('Invalid configuration returned a dispatch route')

    def test_override_precedes_native_i_login_repair_for_all_repair_phases(self):
        for phase in ('prepare_repair', 'repair', 'audit'):
            with self.subTest(phase=phase):
                req = self.request(
                    phase=phase,
                    previous={'native_login_repair': 'xiaohongshu-juguang-commercial-services'},
                    scope={'job_code': 'xhs-juguang-account-flow',
                           'table': 'xhs_juguang_account_flow_daily',
                           'account_name': 'fixture / account_code=wis_bgyxb',
                           'account_id': -789005225900105882},
                )
                self.assertTrue(agent.uses_i_login_repair(req))
                self.assertEqual(agent.remote_target(req)[0], 'rpa-I-project')

    def test_omitted_override_preserves_legacy_i_routes(self):
        for config in ({}, {'source_execution_receivers': {}},
                       {'source_execution_receivers': {'rpa_C': 'rpa-I-project'}}):
            self.config.write_text(json.dumps(config), encoding='utf-8')
            for phase, expected in (('check', 'rpa-I-production'), ('execute', 'rpa-I-production'),
                                    ('audit', 'rpa-I-production'), ('repair', 'rpa-I-project'),
                                    ('prepare_repair', 'rpa-I-project'), ('delivery_audit', 'rpa-I-project')):
                with self.subTest(config=config, phase=phase):
                    self.assertEqual(agent.remote_target(self.request(phase=phase))[0], expected)
            self.assertEqual(agent.remote_target(self.request(project=True))[0], 'rpa-I-project')
            self.assertEqual(agent.remote_target(self.request(period_type='month'))[0], 'rpa-I-project')

    def test_i_override_does_not_change_c_h_k_or_api_routing(self):
        self.config.write_text(json.dumps({'source_execution_receivers': {
            'rpa_I': 'rpa-I-project', 'rpa_C': 'rpa-I-project',
            'rpa_H': 'rpa-I-project', 'rpa_K': 'rpa-I-project', 'api': 'rpa-I-project',
        }}), encoding='utf-8')
        cases = [('rpa_C', 'check', 'rpa_C'), ('rpa_C', 'execute', 'rpa_C'),
                 ('rpa_H', 'check', 'rpa_H_DSH'), ('rpa_H', 'execute', 'rpa_H_DSH'),
                 ('rpa_K', 'check', 'rpa_K'), ('rpa_K', 'execute', 'rpa_K_code'),
                 ('rpa_K', 'repair', 'rpa_K_code')]
        for source, phase, expected in cases:
            with self.subTest(source=source, phase=phase):
                self.assertEqual(agent.remote_target(self.request(source=source, phase=phase))[0], expected)
        self.assertEqual(agent.remote_target(self.request(source='rpa_K', phase='audit',
                                                        original_receiver='rpa_K_code'))[0], 'rpa_K_code')
        self.assertIsNone(agent.remote_target(self.request(source='api')))


if __name__ == '__main__':
    unittest.main()
