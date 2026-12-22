"""Synthetic private LIVE archive. Never opens the real journal or a browser."""
from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

import d_catalog as d
from test_d_catalog import request, NOW, DAY


def write(path, data, at):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data), encoding="utf8")
    os.utime(path, (at, at))


class LiveReceipt(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        root = Path(temp.name).resolve()
        here = root / "apb/cd_fixed"
        for key, path in (("HERE", here), ("ROOT", root)):
            replacement = patch.object(d, key, path)
            replacement.start()
            self.addCleanup(replacement.stop)

        r = next(v for v in d.ROUTES.values() if v["entry"] == "scripts.d_live_backfill")
        req = request(r["key"])
        self.route, self.req = r, req
        ref = req["ref"]
        cursor = dict(pid=987, started=NOW, ended=NOW + 20, seq=5, code=0)
        row = dict(id=501, period=DAY, state="READY", rows_count=1,
                   reported_at=d.datetime.fromtimestamp(NOW+10, d.BJ).isoformat())
        scope = {"day": DAY, "account": r["account_id"]}
        self.args = req, r, cursor, row, scope
        launch = here / "d-receipts" / ref
        targets = req["cd_targets"]
        write(here.parent / "cd-receipts" / ref / "claim.json",
              dict(scope=req["scope"], targets=targets, deadline=req["task_deadline"],
                   started=NOW-5), NOW-4)
        write(launch / "started.json", dict(ref=ref, at=NOW, pid=987, cursor=5,
              entry=r["entry"], deadline=req["task_deadline"], targets=targets), NOW+1)
        write(launch / "exit.json", dict(code=0, at=NOW+20), NOW+20)
        base = root / "var/d_live_exclusive_backfill"
        key = hashlib.sha256(f"{r['table']}:{r['account_id']}:{DAY}:{r['job_code']}".encode()).hexdigest()
        token = hashlib.sha256(ref.encode()).hexdigest()
        self.folder = folder = base / key / token
        write(base / "refs" / (token + ".json"), dict(scope=key, ledger_id=501), NOW+2)
        write(folder / "request.json", dict(directory=str(folder), route=r["key"], ledger=501,
              day=DAY, reported_at=req["baseline_reported"]), NOW+2)
        result = dict(status="completed", started=True, terminal=True,
                      reason="original_ledger_verified", rows_count=1)
        write(folder / "result.json", dict(ledger_id=501, result=result), NOW+12)
        write(folder.parent / "latest.json", dict(ref=token, ledger_id=501, status="completed"), NOW+12)
        write(launch / "launcher.log", dict(ref=ref, **result), NOW+14)
        paths = [folder / name for name in ("capture.json", "complete_0.json",
                                            f"history_{DAY}_{DAY}_1.json")]
        write(paths[0], dict(route=r["key"], day=DAY, files=[paths[1].name]), NOW+3)
        for path in paths[1:]:
            write(path, [1], NOW+3)
        proof = dict(confirmed=True, empty=False, status="IMPORTED", expected_counts={DAY:1},
                     files={str(p):hashlib.sha256(p.read_bytes()).hexdigest() for p in paths})
        self.journal = folder / "availability.sqlite3"
        with closing(sqlite3.connect(self.journal)) as conn, conn:
            conn.execute("CREATE TABLE events(seq,pid,status,outcome,error,identity,scope,proof,created_at)")
            conn.execute("INSERT INTO events VALUES(1,987,'sent','success',null,?,?,?,?)", (
                json.dumps([r["key"],r["table"],DAY,r["account_id"]]),json.dumps(scope),
                json.dumps(proof),d.datetime.fromtimestamp(NOW+6,d.BJ).isoformat()))
        os.utime(self.journal, (NOW+13, NOW+13))

    def test_replay_is_read_only(self):
        before = self.journal.read_bytes()
        for _ in range(2):
            self.assertEqual(d._live_event(*self.args)["outcome"], "success")
        self.assertEqual(self.journal.read_bytes(), before)

    def test_changed_capture_cannot_authorize_success(self):
        write(self.folder / "complete_0.json", [2], NOW+3)
        with self.assertRaises(ValueError):
            d._live_event(*self.args)

    def test_other_request_same_ledger(self):
        write(self.folder.parent / "latest.json",
              dict(ref="b"*64, ledger_id=501, status="completed"), NOW+12)
        with self.assertRaises(ValueError):
            d._live_event(*self.args)

    def test_nonzero_exit(self):
        self.args[2]["code"] = 1
        with self.assertRaises(ValueError):
            d._live_event(*self.args)

    def test_private_journal_with_pending_writes(self):
        write(self.folder / "availability.sqlite3-wal", [], NOW+12)
        with self.assertRaises(ValueError):
            d._live_event(*self.args)
