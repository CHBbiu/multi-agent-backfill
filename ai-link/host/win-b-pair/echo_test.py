"""One echo-only native-agent task, sent and polled through a real stdio MCP server."""
from pathlib import Path
import argparse
import json
import os
import subprocess
import sys
import time


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--pair-root", required=True)
    parser.add_argument("--target", required=True)
    parser.add_argument("--marker", required=True)
    parser.add_argument("--timeout", type=int, default=420)
    args = parser.parse_args()
    root = Path(args.pair_root)
    client = json.loads((root / "client.json").read_text(encoding="utf-8"))
    report_path = root / ("echo-to-" + args.target + ".json")
    report = {"from": client["node"], "to": args.target, "marker": args.marker, "passed": False}
    env = os.environ.copy()
    env.update(
        APB_RELAY_URL=client["relay_url"],
        APB_CALLER_TOKEN_FILE=client["caller_token_file"],
        NO_PROXY="localhost,127.0.0.1,.chatgpt.com,.openai.com",
        PYTHONUTF8="1",
    )
    process = subprocess.Popen(
        [sys.executable, "-X", "utf8", "-m", "apb.mcp_server"],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        text=True, encoding="utf-8", env=env,
        creationflags=subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0,
    )
    counter = 0

    def save():
        report_path.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")

    def rpc(method, params):
        nonlocal counter
        counter += 1
        process.stdin.write(json.dumps({"jsonrpc": "2.0", "id": counter, "method": method, "params": params}) + "\n")
        process.stdin.flush()
        line = process.stdout.readline()
        if not line:
            raise RuntimeError("MCP exited: " + process.stderr.read()[-4000:])
        response = json.loads(line)
        if response.get("error"):
            raise RuntimeError(json.dumps(response["error"], ensure_ascii=False))
        return response["result"]

    def tool(name, values):
        result = rpc("tools/call", {"name": name, "arguments": values})
        data = json.loads(result["content"][0]["text"])
        if result.get("isError"):
            raise RuntimeError(json.dumps(data, ensure_ascii=False))
        return data

    deadline = time.monotonic() + args.timeout

    def finish_request(response):
        while response["status"] in ("queued", "claimed") and time.monotonic() < deadline:
            print(json.dumps({"request": response["id"], "status": response["status"]}), flush=True)
            time.sleep(2)
            response = tool("request_status", {"request_id": response["id"]})
        if response["status"] != "completed" or response.get("is_error"):
            raise RuntimeError(json.dumps(response, ensure_ascii=False))
        return response["result"]

    try:
        rpc("initialize", {"protocolVersion": "2025-06-18", "capabilities": {}, "clientInfo": {"name": "pair-echo-selftest", "version": "1"}})
        visibility = tool("list_peers", {})
        report["visible_peers"] = visibility
        print(json.dumps({"visible_peers": visibility}, ensure_ascii=False), flush=True)
        action_id = ("echo_" + client["node"] + "_" + args.marker)[:100]
        if report_path.exists():
            previous = json.loads(report_path.read_text(encoding="utf-8"))
            if previous.get("marker") == args.marker:
                report.update(previous)
        if not report.get("session_id"):
            started = tool("start_session", {
                "peer": args.target, "workspace": "home", "client_id": action_id,
                "title": "AI link echo " + client["node"] + " to " + args.target,
                "text": "AI link connectivity test. Do not call tools, read or write files, or start other tasks. Reply with exactly this single line and nothing else:\n" + args.marker,
            })
            report["start_request_id"] = started["id"]
            save()
            result = finish_request(started)
            report["session_id"] = result["session_id"]
            save()
        while time.monotonic() < deadline:
            response = finish_request(tool("read_session", {"peer": args.target, "session_id": report["session_id"], "limit": 30}))
            report["final_session"] = response
            last = response.get("last_result")
            print(json.dumps({"session_id": report["session_id"], "status": response.get("status"), "has_final_result": bool(last)}), flush=True)
            save()
            if last:
                texts = [e.get("text", "") for e in response.get("events", []) if e.get("role") == "assistant"]
                report["assistant_text"] = texts[-1].strip() if texts else ""
                report["passed"] = not last.get("is_error") and last.get("exit_code") == 0 and report["assistant_text"] == args.marker
                save()
                print(json.dumps(report, ensure_ascii=False), flush=True)
                return 0 if report["passed"] else 1
            time.sleep(2)
        raise TimeoutError("Echo task did not reach a final result before timeout; inspect the saved request/session before retrying.")
    except Exception as error:
        report["error"] = type(error).__name__ + ": " + str(error)
        save()
        print(json.dumps(report, ensure_ascii=False), flush=True)
        return 1
    finally:
        process.stdin.close()
        try:
            process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            process.terminate()


if __name__ == "__main__":
    raise SystemExit(main())
