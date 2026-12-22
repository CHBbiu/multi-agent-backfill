"""Feishu transport for the dispatcher's group cards, using the group's existing bot."""

import http.client
import json
from contextlib import closing

import win32crypt
from storage import APP_DIR

CHAT_ID = "oc_1d82e403cb9811b25e1e2afdae6d513b"
SETTINGS = APP_DIR.parent / "config/local/hourly-failures.dpapi"


def secrets():
    blob = win32crypt.CryptUnprotectData(SETTINGS.read_bytes(), None, None, None, 1)[1]
    config = json.loads(blob)
    if config["group_chat_id"] != CHAT_ID:
        raise ValueError("机器人目标群不符")
    return config


def request(path, data=None, token=None):
    headers = {"Content-Type": "application/json; charset=utf-8"}
    if token:
        headers["Authorization"] = "Bearer " + token
    body = json.dumps(data, ensure_ascii=False).encode("utf-8") if data else None
    with closing(http.client.HTTPSConnection("open.feishu.cn", timeout=15)) as conn:
        conn.request("POST" if data else "GET", "/open-apis/" + path, body, headers)
        response = conn.getresponse()
        result = json.loads(response.read())
        if response.status != 200 or result.get("code") != 0:
            raise RuntimeError(f"Feishu HTTP {response.status}, code {result.get('code')}, "
                               f"{str(result.get('msg',''))[:450]}")
        return result


def access_token():
    config = secrets()
    result = request(
        "auth/v3/tenant_access_token/internal", {key: config[key] for key in ("app_id", "app_secret")}
    )
    return result["tenant_access_token"]


def deliver(ref, body):
    result = request(
        "im/v1/messages?receive_id_type=chat_id",
        {"receive_id": CHAT_ID, "uuid": ref, "msg_type": "interactive", "content": body},
        access_token(),
    )
    return result["data"]["message_id"]
