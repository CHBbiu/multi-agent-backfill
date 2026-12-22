import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import agent_check
import unknown_agent


class JConnectionTests(unittest.TestCase):
    def test_verified_j_route_selects_writable_peer_for_all_phases(self):
        with tempfile.TemporaryDirectory() as directory:
            cfg = Path(directory) / 'config.toml'
            cfg.write_text('[mcp_servers.ai-link-tail-rpa-j]\ncommand="apb-mcp"\n'
                           '[mcp_servers.ai-link-tail-rpa-j.env]\n'
                           'APB_RELAY_URL="https://desktop-tsprtdc.tail909826.ts.net"\n', encoding='utf-8')
            with patch.object(agent_check, 'PROJECT_CONFIG', cfg):
                self.assertEqual(agent_check.link_for('rpa_J')[0], 'rpa_J_code')
                for phase in ('check', 'execute', 'prepare_repair', 'repair', 'audit', 'delivery_audit'):
                    self.assertEqual(unknown_agent.remote_target({'source': 'rpa_J', 'phase': phase})[0],
                                     'rpa_J_code')

    def test_disabled_or_non_tailnet_j_route_is_not_admitted(self):
        with tempfile.TemporaryDirectory() as directory:
            cfg = Path(directory) / 'config.toml'
            with patch.object(agent_check, 'PROJECT_CONFIG', cfg):
                for enabled, url in [('false', 'https://desktop-tsprtdc.tail909826.ts.net'),
                                     ('true', 'http://desktop-tsprtdc.tail909826.ts.net'),
                                     ('true', 'https://127.0.0.1:18790')]:
                    cfg.write_text('[mcp_servers.ai-link-tail-rpa-j]\ncommand="apb-mcp"\n'
                                   f'enabled={enabled}\n[mcp_servers.ai-link-tail-rpa-j.env]\n'
                                   f'APB_RELAY_URL="{url}"\n', encoding='utf-8')
                    self.assertIsNone(agent_check.link_for('rpa_J'))

    def test_j_never_falls_back_to_unverified_legacy_receiver(self):
        with tempfile.TemporaryDirectory() as directory:
            cfg = Path(directory) / 'config.toml'
            cfg.write_text('[mcp_servers.ai-link-rpa-j]\ncommand="apb-mcp"\nenabled=true\n'
                           '[mcp_servers.ai-link-rpa-j.env]\nAPB_RELAY_URL="https://127.0.0.1:18790"\n'
                           '[mcp_servers.ai-link-tail-rpa-j]\ncommand="apb-mcp"\nenabled=false\n'
                           '[mcp_servers.ai-link-tail-rpa-j.env]\n'
                           'APB_RELAY_URL="https://desktop-tsprtdc.tail909826.ts.net"\n', encoding='utf-8')
            with (patch.object(agent_check, 'PROJECT_CONFIG', cfg),
                  patch.object(unknown_agent, 'PROJECT_CONFIG', cfg)):
                for phase in ('check', 'execute', 'prepare_repair', 'audit'):
                    self.assertIsNone(unknown_agent.remote_target({'source': 'rpa_J', 'phase': phase}))
