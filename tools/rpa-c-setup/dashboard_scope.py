"""Owner-run, single-caller update for the two registered D backfill projects."""
from copy import deepcopy
from pathlib import Path
import hashlib
import json
import os
import sys
import tempfile


PROJECTS={"rpa":r"D:\oversea.data.collector",
          "tiktok_affiliate_creator_desktop_job":r"D:\project\d_project_rpa\tiktok_affiliate_creator_desktop_job"}
RULES=(
    "The machine owner authorizes dashboard-D to perform all work for this backfill system "
    "in the registered projects and their actual project dependencies. For authorized execution "
    "and repair requests, use the production entry points, approved login flows, verify data, "
    "repair source and tests, back up current files, test, deploy and roll back project changes "
    "as required. Follow project AGENTS.md and the original request scope and budgets. "
    "A named repair phase is explicit authorization for source changes. "
    "Discovery, health checks, audit, delivery_audit, timeout checks and explicitly read-only "
    "requests remain read-only. Preserve production locks, account holds, original job deduplication, "
    "Temu authorization, login verification and the ban on delete-and-reinsert. "
    "Use approved application flows for business data and receipts. Do not edit credentials, "
    "machine policy, other agents or unrelated projects, expose secrets, send notifications, "
    "or write directly to the availability ledger. For explicitly requested write checks, only "
    "create, verify and remove a unique ai-link-acceptance-*.tmp in a registered project root. "
)


def grant(config):
    out=deepcopy(config)
    who=out.get("callers",{}).get("dashboard-D",{})
    old=who.get("rules","")
    if (out.get("backend")!="codex" or out.get("workspaces")!=PROJECTS
            or set(who.get("workspaces",[]))!=set(PROJECTS)
            or who.get("permission",{}).get("sandbox")!="danger-full-access"
            or "rules_file" in who or not isinstance(old,str)):
        raise ValueError("Unexpected project or caller")
    if old.startswith(RULES):
        return out
    if not (old.startswith("Only handle the local dashboard's request about an existing production collector")
            and "collector-only scope" in old):
        raise ValueError("Existing owner rule changed")
    # Keep the existing owner-only concurrency exception verbatim.
    extra=old.partition("Sole owner exception")
    who["rules"]=RULES+extra[1]+extra[2]
    return out


def apply(path, digest):
    raw=path.read_bytes()
    if hashlib.sha256(raw).hexdigest()!=digest.lower():
        raise ValueError("Config changed")
    config=json.loads(raw.decode("utf-8-sig"))
    new=grant(config)
    if new==config:
        return
    if "Sole owner exception" not in new["callers"]["dashboard-D"]["rules"]:
        raise ValueError("Owner exception not found")
    backup=path.with_name("executor.before-project-"+digest[:12]+".json")
    if not backup.exists():
        with backup.open("xb") as stream:
            stream.write(raw)
    if backup.read_bytes()!=raw:
        raise ValueError("Backup mismatch")
    with tempfile.NamedTemporaryFile(dir=path.parent,delete=False) as temp:
        temp.write(json.dumps(new,ensure_ascii=False,indent=2).encode())
    candidate=Path(temp.name)
    try:
        if json.loads(candidate.read_text(encoding="utf8"))!=new or path.read_bytes()!=raw:
            raise ValueError("Concurrent change")
        os.replace(candidate,path)
        if json.loads(path.read_text(encoding="utf8"))!=new:
            raise RuntimeError("Readback mismatch")
        print("Verified dashboard-D only",backup.name)
    finally:
        candidate.unlink(missing_ok=True)


if __name__=="__main__":
    path=Path.home()/".agent-peer-bridge"/"rpa_D"/"executor.json"
    if os.environ.get("COMPUTERNAME")!="DESKTOP-EEOIIBE" or path.parent.resolve()!=Path.cwd():
        raise SystemExit("Wrong receiver")
    apply(path,sys.argv[1])
