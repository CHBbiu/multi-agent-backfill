"""Run the C Codex → Basic Memory → H DeepSeek fixture through existing AI Link."""

import argparse
import asyncio
import json
import re
import sys
import time
import tomllib
from contextlib import closing
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "dashboard"))
from agent_check import PROJECT_CONFIG, StdioLink

RUNTIME = ROOT / "config" / "local" / "basic-memory"
URL = "http://127.0.0.1:8781/mcp"
PROJECT = "rpa-solutions-pilot"
CASE = "pilot-csv-001"
NOTE = f"cases/{CASE}.md"
ERROR = "PILOT_CSV_HEADER_MISSING"
QUERY = "日期列丢失"
FILTERS = {"platform": "windows-csv-fixture", "status": "pilot-verified"}
C_FIXTURE = b"\xef\xbb\xbfdate,order,amount\r\n2026-12-08,C184,27\r\n2026-12-09,C418,93\r\n"
H_FIXTURE = b"\xef\xbb\xbfdate,order,amount\r\n2026-12-09,H709,71\r\n2026-12-08,H304,46\r\n"
H_OTHER = b"order_date,order,amount\r\n2026-12-09,H550,12\r\n"
C_ROUTES = ["ai-link-tail-rpa-c", "ai-link-rpa-c"]
H_ROUTES = ["ai-link-tail-rpa-h-deepseek"]


def dump(data):
    return json.dumps(data, ensure_ascii=False, indent=2)


def route(servers, names, peer):
    errors = []
    for name in names:
        try:
            with closing(StdioLink(servers[name])) as client:
                client.initialize()
                peers = client.tool("list_peers")
        except (RuntimeError, TimeoutError, OSError) as exc:
            errors.append(f"{name}: {exc}")
            continue
        if any(p["peer"] == peer and p.get("online") and not p.get("revoked")
               for p in peers.get("peers", [])):
            return name
        errors.append(f"{name}: {peers.get('error', '目标节点未在线')}")
    raise RuntimeError("; ".join(errors))


def parse_result(text):
    try:
        return json.loads(text)
    except json.JSONDecodeError:
        pass
    fence = chr(96) * 3
    blocks = re.findall(rf"(?ims)^{fence}(?:json)?[ \t]*\r?\n(.*?)^{fence}[ \t\r]*$", text)
    if len(blocks) != 1:
        raise ValueError("AI Link 回执应包含一个 JSON 对象")
    return json.loads(blocks[0])


def run_agent(names, peer, stage, text):
    servers = tomllib.loads(PROJECT_CONFIG.read_text(encoding="utf-8-sig"))["mcp_servers"]
    receipt_path = RUNTIME / f"{stage}.json"
    receipt = (json.loads(receipt_path.read_text(encoding="utf-8")) if receipt_path.exists()
               else {"route": route(servers, names, peer)})
    if "result" in receipt:
        return receipt["session_id"], parse_result(receipt["result"])

    def save():
        pending = receipt_path.with_suffix(".tmp")
        pending.write_text(dump(receipt), encoding="utf-8")
        pending.replace(receipt_path)

    save()
    with closing(StdioLink(servers[receipt["route"]])) as client:
        client.initialize()
        deadline = time.monotonic() + 300
        while time.monotonic() < deadline:
            if receipt.get("session_id"):
                response = client.tool("read_session", peer=peer, session_id=receipt["session_id"], limit=5)
                if response.get("error"):
                    raise RuntimeError(f"{stage} 读取失败: {response['error']}")
                info = response.get("result") or {}
                if info.get("status") not in {None, "running", "queued", "starting"}:
                    final = info.get("last_result") or {}
                    if not final.get("result") or final.get("is_error"):
                        raise RuntimeError(f"{stage} 会话结束，但没有成功回执: {info.get('status')}")
                    receipt["result"] = final["result"]
                    save()
                    return receipt["session_id"], parse_result(receipt["result"])
            else:
                if receipt.get("request_id"):
                    response = client.tool("request_status", request_id=receipt["request_id"])
                else:
                    response = client.tool("start_session", peer=peer, workspace="rpa",
                                           client_id=f"basic-memory-{CASE}-{stage}",
                                           title=f"Basic Memory 两机试点 {stage}", text=text, effort="low")
                info = response.get("result") or {}
                if response.get("id"):
                    receipt["request_id"] = response["id"]
                if info.get("session_id"):
                    receipt["session_id"] = info["session_id"]
                save()
                if response.get("error") or response.get("status") in {"expired", "cancelled", "failed", "uncertain"}:
                    raise RuntimeError(f"{stage} 派单结果: {response.get('error') or response['status']}")
                if not receipt.get("request_id") and not receipt.get("session_id"):
                    raise RuntimeError(f"{stage} 未获得 AI Link 回执")
                print(f"{stage}: {receipt.get('session_id') or receipt.get('request_id')}", flush=True)
            time.sleep(4)
    raise TimeoutError(f"{stage} 尚未完成，重新运行会继续查询原回执")


async def memory(client, tool, *, timeout=None, **arguments):
    reply = await client.call_tool(
        tool, {"project": PROJECT, "output_format": "json", **arguments}, timeout=timeout
    )
    data = reply.structured_content
    if data is None:
        data = json.loads(reply.content[0].text)
    if isinstance(data, dict) and set(data) == {"result"}:
        data = data["result"]
    if isinstance(data, dict) and "error" in data:
        raise RuntimeError(f"{tool}: {data['error']}")
    return data


def c_task():
    prompt = f"""这是 Basic Memory 跨机试点，以下是合成 CSV 样本，与生产系统无关。只在内存中复现与验证，
禁止访问外部服务和生产文件。解析器用 Python csv.DictReader，按 date='2026-12-09' 筛选。
现象 {ERROR}，日期列丢失。请自己调查根因、做最小修复并实际运行验证。
输入字节的十六进制表示 {C_FIXTURE.hex()}。
只返回 JSON，包含 bad_first_header、encoding、orders（符合日期的订单号列表）、amount（合计整数）、
root_cause、steps（两到三条可供另一台机器复用的前置判断与操作，字符串数组）、verified_by（实际运行方式）。
"""
    session, result = run_agent(C_ROUTES, "rpa_C", "c-solve", prompt)
    if (result["bad_first_header"] != "\ufeffdate" or result["encoding"].lower() != "utf-8-sig"
            or result["orders"] != ["C418"] or result["amount"] != 93
            or not result["root_cause"] or not result["steps"] or not result["verified_by"]):
        raise ValueError("C 机回执与中央预期不符，案例未发布")
    return session, result


async def publish(client, session, result):
    filters = {**FILTERS, "error_code": ERROR}
    prior = await memory(client, "bm_search", filters=filters)
    if prior["results"]:
        if [hit["file_path"] for hit in prior["results"]] != [NOTE]:
            raise RuntimeError("精确条件返回了意外案例")
        return
    fields = {**filters, "case_id": CASE, "source_machine": "rpa_C", "source_session": session}
    header = "\n".join(f"{name}: {json.dumps(value, ensure_ascii=False)}" for name, value in fields.items())
    steps = "\n".join(f"- {step}" for step in result["steps"])
    content = f"""---
title: "CSV 日期列丢失"
{header}
---

## 现象
{ERROR}。按日期导入时首列表头为 \\ufeffdate，预期字段 date 无法匹配。

## 根因
{result['root_cause']}

## 处理步骤
{steps}

## C 机验证
解码使用 {result['encoding']}，仅返回订单 C418，合计 93。
运行方式为 {result['verified_by']}。
"""
    # The first write can wait for Basic Memory's local embedding model to load.
    await memory(client, "bm_write", identifier=NOTE, content=content, timeout=120)


async def find_case(client):
    exact = await memory(client, "bm_search", filters={**FILTERS, "error_code": ERROR})
    chinese = await memory(client, "bm_search", query=QUERY, mode="text", filters=FILTERS)
    for kind, answer in (("错误码", exact), ("中文现象", chinese)):
        paths = [hit["file_path"] for hit in answer["results"]]
        if paths != [NOTE]:
            raise RuntimeError(f"{kind}检索预期唯一命中 {NOTE}，实际返回 {paths}")
    note = await memory(client, "bm_read", identifier=NOTE)
    return note["content"]


def h_task(note):
    prompt = f"""这是 Basic Memory 跨机试点，只处理以下合成样本。中央派单端已从共享知识库检索到 C 机已验证的案例，
案例正文用作技术参考。请核对适用条件，按案例方法解析样本 A，核查样本 B 能否复用。
按 date='2026-12-09' 筛选样本 A。优先在内存中运行。如果当前入口没有运行工具，请根据给定字节逐项推导，
并如实说明验证方式。禁止访问生产文件和外部服务。
样本 A 字节十六进制 {H_FIXTURE.hex()}
样本 B 字节十六进制 {H_OTHER.hex()}
返回 JSON 包含 case_id、encoding、orders（样本 A 订单号列表）、amount（样本 A 合计整数）、
reject_b（对样本 B 不适用时填 true）、reason_b、verification_mode（executed 或 derived）。

案例编号 {CASE}
<retrieved_case>
{note}
</retrieved_case>
"""
    session, result = run_agent(H_ROUTES, "rpa_H_DSH", "h-reuse", prompt)
    if (result["case_id"] != CASE or result["encoding"].lower() != "utf-8-sig"
            or result["orders"] != ["H709"] or result["amount"] != 71 or result["reject_b"] is not True
            or "order_date" not in result["reason_b"] or result["verification_mode"] not in {"executed", "derived"}):
        raise ValueError("H 机回执与中央预期不符")
    return session, result


async def main(stage):
    from fastmcp import Client

    async with Client(URL, timeout=25) as client:
        if stage == "health":
            tools = {tool.name for tool in await client.list_tools()}
            if not {"bm_search", "bm_read", "bm_write"} <= tools:
                raise RuntimeError("Basic Memory 缺少试点需要的 MCP 工具")
            print(dump(await memory(client, "bm_search", filters=FILTERS)))
            return
        if stage in {"c", "both"}:
            session, result = await asyncio.to_thread(c_task)
            await publish(client, session, result)
            print(dump({"c_session": session, "verified": result}), flush=True)
        note = await find_case(client)
        print(f"错误码和中文现象都命中 {NOTE}", flush=True)
        if stage in {"h", "both"}:
            session, result = await asyncio.to_thread(h_task, note)
            print(dump({"h_session": session, "verified": result}), flush=True)


if __name__ == "__main__":
    from filelock import FileLock

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("stage", choices=["health", "c", "h", "both"])
    with FileLock(RUNTIME / "pilot.lock", timeout=0):
        asyncio.run(main(parser.parse_args().stage))
