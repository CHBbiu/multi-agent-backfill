import unittest
from copy import deepcopy

from dashboard_scope import grant


class DashboardScope(unittest.TestCase):
    def setUp(self):
        self.cfg = dict(backend="codex",max_running=5,workspaces={
            "rpa":r"D:\oversea.data.collector",
            "tiktok_affiliate_creator_desktop_job":r"D:\project\d_project_rpa\tiktok_affiliate_creator_desktop_job"},
            callers={"dashboard-D":dict(workspaces=["rpa","tiktok_affiliate_creator_desktop_job"],
                permission={"sandbox":"danger-full-access"},
                rules="Only handle the local dashboard's request about an existing production collector in this workspace. collector-only scope")})

    def test_only_d_project_rules(self):
        before=deepcopy(self.cfg)
        after=grant(self.cfg)
        self.assertEqual(self.cfg,before)
        self.assertEqual(grant(after),after)
        rules=after["callers"]["dashboard-D"]["rules"]
        self.assertIn("repair",rules)
        self.assertIn("deploy",rules)
        self.assertIn("read-only",rules)
        self.assertIn("Temu",rules)
        before["callers"]["dashboard-D"]["rules"]=rules
        self.assertEqual(before,after)

    def test_reject_drift(self):
        for bad in ["other-caller","other-root","new-rule","other-workspace"]:
            cfg=deepcopy(self.cfg)
            if bad=="other-caller":cfg["callers"]={}
            if bad=="other-root":cfg["workspaces"]["rpa"]=r"D:\unrelated"
            if bad=="new-rule":cfg["callers"]["dashboard-D"]["rules"]="owner changed scope"
            if bad=="other-workspace":cfg["callers"]["dashboard-D"]["workspaces"].append("personal")
            with self.assertRaises(ValueError):
                grant(cfg)
