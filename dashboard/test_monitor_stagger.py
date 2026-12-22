import json
import os
import subprocess
import unittest
from pathlib import Path

from unknown_watch import next_indexed_delay, POLL_SECONDS, FRESH_SECONDS


class TestMonitorStagger(unittest.TestCase):
    def test_scan_rejoins_wall_clock_after_restart_and_variable_query_times(self):
        self.assertEqual(POLL_SECONDS, 300)
        for seconds in (0, 4, 7.5, 8, 9, 57, 61, 181.25, 299, 300, 86399):
            now = 1797350400 + seconds
            delay = next_indexed_delay(now)
            self.assertGreater(delay, 0)
            self.assertLessEqual(delay, POLL_SECONDS)
            self.assertEqual((now + delay) % POLL_SECONDS, 8)
            self.assertLess(delay, FRESH_SECONDS)

    @unittest.skipUnless(os.name == 'nt', 'Windows Task Scheduler')
    def test_install_times_across_midnight(self):
        # Exercise only the scheduling calculation. Never execute the installer in tests.
        source = Path(__file__).with_name('install-monitor-checks.ps1').read_text(encoding='utf-8-sig')
        for name,minute in [('Report',1), ('Receipt',3)]:
            self.assertIn(f"RPA-Unknown-{name}-Audit",source)
            self.assertIn(f"{name.lower()}_audit.py'; Minutes=5; Offset={minute}",source)
        start = source.index("function Get-NextAuditStart")
        end = source.index("\n}", start)+2
        script = source[start:end] + r"""
        $now=[datetime]'2026-12-16T23:58:12'
        @(1,3) | ForEach-Object {
            (Get-NextAuditStart -Now $now -Offset $_).ToString('yyyyMMdd HH:mm:ss')
        } | ConvertTo-Json -Compress
        """
        data=json.loads(subprocess.check_output(
            ['powershell.exe','-NoProfile','-NonInteractive','-Command',script],timeout=45))
        self.assertEqual(data,['20261217 00:01:00','20261217 00:03:00'])
